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

package io.questdb.test.griffin.model;

import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.QueryModelWrapper;
import org.junit.Assert;
import org.junit.Test;

public class QueryModelWrapperTest {

    @Test
    public void testImpliedKeyOuterJoinReadsDelegate() {
        final QueryModel model = QueryModel.FACTORY.newInstance();
        final QueryModelWrapper wrapper = new QueryModelWrapper().of(model, 1);
        Assert.assertFalse(wrapper.isImpliedKeyOuterJoin());
        model.setImpliedKeyOuterJoin(true);
        Assert.assertTrue(wrapper.isImpliedKeyOuterJoin());
        try {
            wrapper.setImpliedKeyOuterJoin(false);
            Assert.fail("a wrapper must not change the model that it shares");
        } catch (UnsupportedOperationException ignore) {
        }
        Assert.assertTrue(model.isImpliedKeyOuterJoin());
    }

    @Test
    public void testMasterNullRejectedReadsDelegate() {
        final QueryModel model = QueryModel.FACTORY.newInstance();
        final QueryModelWrapper wrapper = new QueryModelWrapper().of(model, 1);
        Assert.assertFalse(wrapper.isMasterNullRejected());
        model.setMasterNullRejected(true);
        Assert.assertTrue(wrapper.isMasterNullRejected());
        try {
            wrapper.setMasterNullRejected(false);
            Assert.fail("a wrapper must not change the model that it shares");
        } catch (UnsupportedOperationException ignore) {
        }
        Assert.assertTrue(model.isMasterNullRejected());
    }

    @Test
    public void testMovableAfterOuterJoinsReadsDelegate() {
        // A wrapper reads the model that its shared cursor shares, and leaves the model to its owner
        final QueryModel model = QueryModel.FACTORY.newInstance();
        final QueryModelWrapper wrapper = new QueryModelWrapper().of(model, 1);
        Assert.assertFalse(wrapper.isMovableAfterOuterJoins());
        model.setMovableAfterOuterJoins(true);
        Assert.assertTrue(wrapper.isMovableAfterOuterJoins());
        try {
            wrapper.setMovableAfterOuterJoins(false);
            Assert.fail("a wrapper must not change the model that it shares");
        } catch (UnsupportedOperationException ignore) {
        }
        Assert.assertTrue(model.isMovableAfterOuterJoins());
    }

    @Test
    public void testViewNameIsTheDelegatesAndCascadesStopAtTheWrapper() {
        final QueryModel model = QueryModel.FACTORY.newInstance();
        final QueryModelWrapper wrapper = new QueryModelWrapper().of(model, 1);
        final ExpressionNode viewNameExpr = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, "v", 0, 0);
        // A model that reads through a view gives the view to the models it holds, a wrapper included. The cascade
        // leaves the delegate as it is, whether it reaches the wrapper before the place that holds the delegate,
        final QueryModel holder = QueryModel.FACTORY.newInstance();
        holder.setViewNameExpr(viewNameExpr);
        holder.setNestedModel(wrapper);
        Assert.assertNull(model.getViewNameExpr());
        Assert.assertNull(wrapper.getViewNameExpr());
        // or after it.
        model.setViewNameExpr(viewNameExpr);
        holder.setViewNameExpr(viewNameExpr);
        Assert.assertSame(viewNameExpr, model.getViewNameExpr());
        Assert.assertSame(viewNameExpr, wrapper.getViewNameExpr());
    }

    @Test
    public void testWrittenInViewIsTheDelegatesAndReadOnly() {
        final QueryModel model = QueryModel.FACTORY.newInstance();
        final QueryModelWrapper wrapper = new QueryModelWrapper().of(model, 1);
        Assert.assertFalse(wrapper.isWrittenInView());
        model.setWrittenInView(true);
        Assert.assertTrue(wrapper.isWrittenInView());
        // the wrapper shares the model with another place of the query, and only the parser marks a model
        Assert.assertThrows(UnsupportedOperationException.class, () -> wrapper.setWrittenInView(false));
        Assert.assertTrue(model.isWrittenInView());
    }
}
