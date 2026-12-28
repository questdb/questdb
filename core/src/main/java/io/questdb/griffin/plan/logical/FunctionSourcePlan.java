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

package io.questdb.griffin.plan.logical;

import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjectFactory;
import org.jetbrains.annotations.Nullable;

/**
 * A prepared table-function relation; executable ownership belongs to the compiler.
 */
public final class FunctionSourcePlan extends LeafPlan {
    public static final ObjectFactory<FunctionSourcePlan> FACTORY = FunctionSourcePlan::new;
    private final ParquetPushdown pushdown = new ParquetPushdown();
    private final OutputSchema recordSchema = new OutputSchema();
    private final IntList sourceColumnIndexes = new IntList();
    private RequirementFact administrativeFact;
    private CharSequence bindingAlias;
    private boolean hasExternalDataSource;
    private boolean isDeterministic;
    private boolean isEmpty;
    private boolean isPageFrameSupported;
    private boolean isProjectable;
    private boolean isRandomAccess;
    private boolean isStableAcrossRewinds;
    private RequirementFact nonDeterministicFact;
    private int orderedColumnIndex = -1;
    private CharSequence qbName;
    private CharSequence recordName;
    private PhysicalProperties.ScanDirection scanDirection = PhysicalProperties.ScanDirection.UNKNOWN;

    @Override
    void ownNames() {
        super.ownNames();
        bindingAlias = Chars.toString(bindingAlias);
        qbName = Chars.toString(qbName);
        recordSchema.ownNames();
        recordName = Chars.toString(recordName);
    }

    @Override
    public void clear() {
        super.clear();
        pushdown.clear();
        recordSchema.clearAndTrim();
        sourceColumnIndexes.clear();
        administrativeFact = null;
        bindingAlias = null;
        hasExternalDataSource = false;
        isDeterministic = false;
        isEmpty = false;
        isPageFrameSupported = false;
        isProjectable = false;
        isRandomAccess = false;
        isStableAcrossRewinds = false;
        nonDeterministicFact = null;
        orderedColumnIndex = -1;
        qbName = null;
        recordName = null;
        scanDirection = PhysicalProperties.ScanDirection.UNKNOWN;
    }

    /**
     * Copies the physical properties of the source factory, which the table function builds once it is bound.
     */
    public void copyPhysicalProperties(FunctionSourcePlan source) {
        isEmpty = source.isEmpty;
        isPageFrameSupported = source.isPageFrameSupported;
        isRandomAccess = source.isRandomAccess;
        orderedColumnIndex = source.orderedColumnIndex;
        scanDirection = source.scanDirection;
    }

    /**
     * The fact of the first call or SHOW statement binding admitted for the source that needs the Enterprise security
     * context of the caller, or null, see
     * {@link io.questdb.griffin.SqlExecutionRequirements#REQUIRES_ENTERPRISE_SECURITY_CONTEXT}. Binding admits such a
     * source in a sub-query nested in a view's PIVOT IN subquery, and code generation rejects it where it takes the
     * source while it generates that subquery, see {@link io.questdb.griffin.TableFunctionSources}.
     */
    public RequirementFact getAdministrativeFact() {
        return administrativeFact;
    }

    /**
     * The alias the query gives this table-function source, or null for none.
     */
    public @Nullable CharSequence getBindingAlias() {
        return bindingAlias;
    }

    /**
     * The {@code qb_name} of the query block that bound this source, or null when the block has none.
     */
    public @Nullable CharSequence getQbName() {
        return qbName;
    }

    /**
     * The Parquet row-group pushdown conditions of the predicate of the filter over the source, which operator planning
     * records, see {@link ParquetPushdown}.
     */
    public ParquetPushdown getPushdown() {
        return pushdown;
    }

    /**
     * The fact of the first non-deterministic function binding or external data source created for the source, the
     * call or its arguments, for a context that refuses them, or null, see
     * {@link io.questdb.griffin.NonDeterministicCalls}.
     */
    public RequirementFact getNonDeterministicFact() {
        return nonDeterministicFact;
    }

    /**
     * The column of the source factory whose values follow the order the factory emits its rows in, see
     * {@link #getScanDirection()}, or -1 for none.
     */
    public int getOrderedColumnIndex() {
        return orderedColumnIndex;
    }

    /**
     * The name of the single RECORD column that carries each source row, or null for a plain source.
     */
    public CharSequence getRecordName() {
        return recordName;
    }

    public OutputSchema getRecordSchema() {
        return recordSchema;
    }

    /**
     * The order the source factory emits its rows in.
     */
    public PhysicalProperties.ScanDirection getScanDirection() {
        return scanDirection;
    }

    public IntList getSourceColumnIndexes() {
        return sourceColumnIndexes;
    }

    /**
     * True when the table function reads a data source outside the database.
     */
    public boolean hasExternalDataSource() {
        return hasExternalDataSource;
    }

    /**
     * True when every cursor the source opens within one execution yields the same rows in the same order.
     */
    public boolean isDeterministic() {
        return isDeterministic;
    }

    /**
     * True when the source factory returns no rows, as the factory of a catalogue function that holds none does.
     */
    public boolean isEmpty() {
        return isEmpty;
    }

    /**
     * True when the source factory supports page-frame cursors.
     */
    public boolean isPageFrameSupported() {
        return isPageFrameSupported;
    }

    /**
     * True when the source reads only the columns its output keeps, so pruning saves work.
     */
    public boolean isProjectable() {
        return isProjectable;
    }

    /**
     * True when the cursor of the source factory supports random access.
     */
    public boolean isRandomAccess() {
        return isRandomAccess;
    }

    /**
     * True when every pass over one open cursor of the source yields the same rows, see
     * {@link io.questdb.cairo.sql.RecordCursorFactory#isStableAcrossRewinds()}. It asks less than
     * {@link #isDeterministic()}: a second cursor of {@code read_parquet()} may see that the file changed, but an open
     * one reads the file it opened.
     */
    public boolean isStableAcrossRewinds() {
        return isStableAcrossRewinds;
    }

    public FunctionSourcePlan of(int position) {
        setPosition(position);
        return this;
    }

    public void setAdministrativeFact(RequirementFact fact) {
        administrativeFact = fact;
    }

    public void setBindingAlias(@Nullable CharSequence bindingAlias) {
        this.bindingAlias = bindingAlias;
    }

    public void setQbName(@Nullable CharSequence qbName) {
        this.qbName = qbName;
    }

    public void setDeterministic(boolean isDeterministic) {
        this.isDeterministic = isDeterministic;
    }

    public void setEmpty(boolean isEmpty) {
        this.isEmpty = isEmpty;
    }

    public void setExternalDataSource(boolean hasExternalDataSource) {
        this.hasExternalDataSource = hasExternalDataSource;
    }

    public void setNonDeterministicFact(RequirementFact fact) {
        nonDeterministicFact = fact;
    }

    public void setPageFrameSupported(boolean isPageFrameSupported) {
        this.isPageFrameSupported = isPageFrameSupported;
    }

    public void setProjectable(boolean isProjectable) {
        this.isProjectable = isProjectable;
    }

    public void setRandomAccess(boolean isRandomAccess) {
        this.isRandomAccess = isRandomAccess;
    }

    public void setStableAcrossRewinds(boolean isStableAcrossRewinds) {
        this.isStableAcrossRewinds = isStableAcrossRewinds;
    }

    public void setRecordName(CharSequence recordName) {
        this.recordName = recordName;
    }

    /**
     * Records the order the source factory emits its rows in, see {@link #getScanDirection()}, and the column whose
     * values follow it, see {@link #getOrderedColumnIndex()}.
     */
    public void setScanOrder(PhysicalProperties.ScanDirection scanDirection, int orderedColumnIndex) {
        this.scanDirection = scanDirection;
        this.orderedColumnIndex = orderedColumnIndex;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.recordFields("recordSchema", recordSchema);
        visitor.facts("sourceColumnIndexes", sourceColumnIndexes);
        pushdown.visitFacts(visitor);
        visitor.fact("administrativeFact", administrativeFact);
        visitor.fact("bindingAlias", bindingAlias);
        visitor.fact("hasExternalDataSource", hasExternalDataSource);
        visitor.fact("isDeterministic", isDeterministic);
        visitor.fact("isEmpty", isEmpty);
        visitor.fact("isPageFrameSupported", isPageFrameSupported);
        visitor.fact("isProjectable", isProjectable);
        visitor.fact("isRandomAccess", isRandomAccess);
        visitor.fact("isStableAcrossRewinds", isStableAcrossRewinds);
        visitor.fact("nonDeterministicFact", nonDeterministicFact);
        visitor.fact("orderedColumnIndex", orderedColumnIndex);
        visitor.fact("qbName", qbName);
        visitor.fact("recordName", recordName);
        visitor.fact("scanDirection", scanDirection);
    }
}
