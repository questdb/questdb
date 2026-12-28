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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

/**
 * A batch that leaves its producer: a view of the producer's output and one reference to each distinct owner of the
 * storage the view reads. Its producer publishes it again only after the consumer has released it.
 */
public final class BatchLease implements QuietCloseable, Consumer<BatchView> {
    private final @Nullable BatchDriver driver;
    // the distinct owners the published view reads, each holding one reference
    private final ObjList<BufferOwner> owners = new ObjList<>();
    private final BatchView view;
    // the error of the row that the view stands for, or null before the first one
    private @Nullable AsyncQueryErrorState rowError;
    // whether the driver has the lease among those it may publish again, which it reads and writes under their lock
    private boolean isFree;
    private int ordinal;

    /**
     * {@code driver}: the driver that publishes the batch to a delivery of its segment, or null for a reader that
     * publishes its batches itself.
     */
    public BatchLease(@Nullable BatchDriver driver, int columnCount) {
        this.driver = driver;
        this.view = new BatchView(columnCount, 1);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(releaseOwners(null), view));
    }

    @Override
    public void accept(BatchView result) {
        final AsyncQueryErrorState error = result.getRowError();
        if (error != null) {
            // the producer goes on with the next row, so the lease has a copy
            if (rowError == null) {
                rowError = new AsyncQueryErrorState();
            }
            rowError.clear();
            rowError.setError(error.buildException());
            view.clearEncodedBlock();
            view.setRowCount(0);
            view.setRowError(rowError);
            return;
        }
        if (driver != null && driver.tryEncodeLease(result, this)) {
            return;
        }
        view.clearEncodedBlock();
        for (int i = 0, n = view.getColumnCount(); i < n; i++) {
            view.getColumn(i).copyFrom(result.getColumn(i));
        }
        view.passRows(result);
        view.setRowError(null);
        if (driver != null) {
            driver.getWindowCopier().copySmallWindows(view, this, driver.isParallelDelivery());
        } else {
            view.retainColumns(this);
        }
    }

    /**
     * Takes ownership of a driver-encoded {@link EncodedBlock} whose initial reference (refcount = 1)
     * belongs to this lease, dropping raw column references so source windows and stage buffers can
     * be reused immediately.
     */
    void adoptEncodedBlock(EncodedBlock block, int rowCount) {
        assert owners.size() == 0;
        owners.checkCapacity(owners.size() + 1);
        view.clearViews();
        view.setEncodedBlock(block, rowCount);
        owners.add(block);
    }

    int getOrdinal() {
        return ordinal;
    }

    BatchDriver getOwner() {
        assert driver != null;
        return driver;
    }

    /**
     * The distinct owners of the storage the published view reads.
     */
    public ObjList<BufferOwner> getStorageOwners() {
        return owners;
    }

    public BatchView getView() {
        return view;
    }

    boolean isFree() {
        return isFree;
    }

    void setFree(boolean isFree) {
        this.isFree = isFree;
    }

    void setOrdinal(int ordinal) {
        this.ordinal = ordinal;
    }

    /**
     * Lets go of the owners the published view reads, so the lease can publish again.
     */
    public @Nullable Throwable releaseOwners(@Nullable Throwable failure) {
        failure = view.release(failure);
        for (int i = 0, n = owners.size(); i < n; i++) {
            try {
                failure = owners.getQuick(i).release(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        owners.clear();
        return failure;
    }

    void retain(@Nullable BufferOwner owner) {
        if (owner != null && owners.indexOf(owner) < 0) {
            owners.checkCapacity(owners.size() + 1);
            owner.retain();
            owners.add(owner);
            retain(owner.getPages());
        }
    }
}
