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

import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import org.jetbrains.annotations.Nullable;

/**
 * The source of a driver whose morsels another pipeline of the driver puts out: that of the branch of a UNION ALL which
 * holds the morsel, see {@link UnionInput}, or that of the rows which the execution chose of two, see {@link EitherInput}.
 * The windows the driver admits are those of the source of that pipeline.
 */
public abstract class PipelineSource implements DriverSource {
    // the pipeline that puts out the claimed morsel
    protected DriverPipeline pipeline;
    protected long demand;
    protected long enoughRows;

    @Override
    public long aheadWindowBytes() {
        return pipeline.getSource().aheadWindowBytes();
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        demand = enoughRows = Long.MAX_VALUE;
    }

    @Override
    public int claimedRows() {
        return pipeline.claimedRows();
    }

    @Override
    public void demand(long rows, long enoughRows) {
        demand = rows;
        this.enoughRows = enoughRows;
    }

    @Override
    public void finishFrame() {
        pipeline.getSource().finishFrame();
    }

    @Override
    public void forgetMorselPages() {
        pipeline.getSource().forgetMorselPages();
    }

    @Override
    public void forgetPages() {
        pipeline.getSource().forgetPages();
    }

    @Override
    public int getBatchRows() {
        return pipeline.getSource().getBatchRows();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return pipeline.getSymbolTable(columnIndex);
    }

    @Override
    public boolean isHeld() {
        return pipeline.getSource().isHeld();
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        return pipeline != null ? pipeline.leaveMorsel(failure) : failure;
    }

    @Override
    public void limitWindow(int rows) {
        pipeline.getSource().limitWindow(rows);
    }

    @Override
    public void freeWarmStorages() {
        pipeline.getSource().freeWarmStorages();
    }

    @Override
    public void limitWindowBytes(long bytes) {
        pipeline.getSource().limitWindowBytes(bytes);
    }

    @Override
    public boolean looksUpFrames() {
        return pipeline.looksUpFrames();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return pipeline.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        return pipeline.next(demand, enoughRows);
    }

    @Override
    public void openMorsel(int ordinal) {
        pipeline.openMorsel(ordinal);
    }

    @Override
    public long pendingDictionaryPageBytes() {
        return pipeline.isReadingLateRows() ? 0 : pipeline.getSource().pendingDictionaryPageBytes();
    }

    @Override
    public long pendingPageBytes(int rows) {
        return pipeline.getSource().pendingPageBytes(rows);
    }

    @Override
    public int pendingWindowRows() {
        return pipeline.isReadingLateRows() ? 0 : pipeline.getSource().pendingWindowRows();
    }

    @Override
    public long readWindowBytes(long windowBytes) {
        return pipeline.getSource().readWindowBytes(windowBytes);
    }

    @Override
    public boolean hasSpareMemory() {
        return pipeline.getSource().hasSpareMemory();
    }

    @Override
    public void releaseSpareMemory() {
        pipeline.getSource().releaseSpareMemory();
    }

    @Override
    public void serveLongBatches() {
        pipeline.serveLongBatches();
    }

    @Override
    public void serveNormalBatches() {
        pipeline.serveNormalBatches();
    }

    @Override
    public void setBatchByteLimit(long bytes) {
        pipeline.setBatchByteLimit(bytes);
    }

    @Override
    public void setWindowByteLimit(long bytes) {
        pipeline.getSource().setWindowByteLimit(bytes);
    }

    @Override
    public long windowByteLimit(BufferOwner owner) {
        return pipeline.getSource().windowByteLimit(owner);
    }

    @Override
    public long windowRowBytes() {
        return pipeline.getSource().windowRowBytes();
    }
}
