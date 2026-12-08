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

import io.questdb.std.ObjectFactory;

/**
 * A decorrelation domain's read of the rows of the master input that defines its outer columns, its source, see
 * {@link ReadPlan}. The source is an input the join orders before the step that holds the read, so the generator
 * builds the source first and the join's cursor holds the source's cursor while the read's cursor lives. Only a pass
 * that relates the read to its source follows {@link #getSource()}: column pruning, which keeps the source columns the
 * read reads, operator planning and physical properties, which read the source's planned facts, the plan copier, the
 * verifiers and the generator. Source read inlining keeps a read only where a GROUP BY of the source may serve it a
 * shared cursor, see {@link LogicalPlans#sharedReadTarget}, or where the generator could not build the source again
 * for it, see {@link Shape#REREADABLE}; it replaces any other read with a copy of the source, which the later passes
 * plan like any other plan.
 */
public final class SourceReadPlan extends ReadPlan {
    public static final ObjectFactory<SourceReadPlan> FACTORY = SourceReadPlan::new;
    private Shape shape;
    private LogicalPlan sharedHead;
    private JoinInput source;

    /**
     * Reads the column at {@code index} of the source's output through a column of its own, {@code columnId}, of the
     * same name and type.
     */
    public void addColumn(int columnId, int index, boolean isVisible) {
        final OutputSchema sourceOutput = source.getInput().getOutput();
        getOutput().add(columnId, sourceOutput.getColumnName(index), sourceOutput.getColumnType(index), isVisible);
        getOutput().setSymbolTableStatic(getOutput().getColumnCount() - 1, sourceOutput.isSymbolTableStatic(index));
        getTargetColumnIds().add(sourceOutput.getColumnId(index));
    }

    @Override
    public void clear() {
        super.clear();
        shape = null;
        sharedHead = null;
        source = null;
    }

    /**
     * The head of the set operations of the source, see {@link LogicalPlans#leadingBranch}, that a build of the source
     * again for the read, see {@link ReadPlan.Algorithm#REGENERATED}, reads through a shared cursor of the factory the
     * generator built for the head before the read, as operator planning records it; null when the build reads none.
     */
    public LogicalPlan getSharedHead() {
        checkPhysicalRead("SourceReadPlan.sharedHead");
        return sharedHead;
    }

    /**
     * How the generator reads the source's rows where its factory serves the read no shared cursor, as operator
     * planning records it before it plans the query level of the read, see {@link PlanToFactoryRules#sourceReadShape};
     * null before.
     */
    public Shape getShape() {
        checkPhysicalRead("SourceReadPlan.shape");
        return shape;
    }

    public JoinInput getSource() {
        return source;
    }

    /**
     * The plan of the source input.
     */
    @Override
    public LogicalPlan getTarget() {
        return source.getInput();
    }

    public SourceReadPlan of(JoinInput source, int position) {
        this.source = source;
        setPosition(position);
        return this;
    }

    public void setShape(Shape shape) {
        this.shape = shape;
    }

    public void setSharedHead(LogicalPlan sharedHead) {
        this.sharedHead = sharedHead;
    }

    /**
     * Reads the copy of the source when the plan copier copies the join that holds both.
     */
    public void setSource(JoinInput source) {
        checkRewritable("SourceReadPlan.setSource");
        this.source = source;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.fact("shape", shape);
        visitor.reference("sharedHead", sharedHead);
        visitor.reference("source", source);
    }

    /**
     * How the generator reads the rows of a source read's source where the source's factory serves the read no shared
     * cursor, as far as the shape of the source decides it, see {@link PlanToFactoryRules#sourceReadShape}.
     */
    public enum Shape {
        /**
         * Every evaluation of the source yields the same rows of the columns the read reads, see
         * {@link LogicalPlans#isResultStable}, and the generator may build the source again for the read, see
         * {@link LogicalPlans#isRebuildableForSourceRead}: it builds the source again, see
         * {@link ReadPlan.Algorithm#REGENERATED}. Source read inlining replaces such a read with a copy of the source
         * unless a GROUP BY of the source may serve the read a shared cursor.
         */
        REREADABLE,
        /**
         * No copy of the source's rows can hold one of its columns, see {@link PlanToFactoryRules#copyRejectedColumn},
         * and the generator may build the source again for the read: it builds the source again, as it did for every
         * source before source reads.
         */
        REBUILT,
        /**
         * The generator reads a copy of the source's rows through a shared cursor, see {@link RowCopy#SHARED}.
         */
        ROW_COPY,
        /**
         * The generator may neither build the source again nor copy its rows: source read inlining replaces the read
         * with a copy of the source's plan, and operator planning rejects a read it kept.
         */
        UNREADABLE;

        /**
         * Whether the generator builds the source again for the read.
         */
        public boolean isRebuilt() {
            return this == REREADABLE || this == REBUILT;
        }
    }
}
