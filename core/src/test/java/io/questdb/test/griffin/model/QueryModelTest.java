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
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import org.junit.Assert;
import org.junit.Test;

public class QueryModelTest {

    @Test
    public void testAddBottomUpColumnIfNotExistsPreservesExistingOnDuplicateAlias() {
        final QueryModel model = QueryModel.FACTORY.newInstance();
        final QueryColumn original = new QueryColumn().of(
                "k",
                ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, "k", 0, 0)
        );
        final QueryColumn duplicateExact = new QueryColumn().of(
                "k",
                ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "'k'", 0, 0)
        );
        final QueryColumn duplicateUpper = new QueryColumn().of(
                "K",
                ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "'K'", 0, 0)
        );

        model.addBottomUpColumnIfNotExists(original);
        model.addBottomUpColumnIfNotExists(duplicateExact);
        model.addBottomUpColumnIfNotExists(duplicateUpper);

        Assert.assertEquals(1, model.getBottomUpColumns().size());
        Assert.assertSame(original, model.getBottomUpColumns().getQuick(0));
        Assert.assertSame(original, model.getAliasToColumnMap().get("k"));
        Assert.assertSame(original, model.getAliasToColumnMap().get("K"));
        Assert.assertEquals("k", model.getAliasToColumnNameMap().get("k"));
        Assert.assertEquals("k", model.getColumnNameToAliasMap().get("k"));
        Assert.assertNull(model.getColumnNameToAliasMap().get("'K'"));
        Assert.assertEquals(1, model.getWildcardColumnNames().size());
        Assert.assertEquals(0, model.getColumnAliasIndex("k"));
    }

    @Test
    public void testAddFieldReturnsFalseAndLeavesMapsUnchangedOnDuplicateAlias() {
        final QueryModel model = QueryModel.FACTORY.newInstance();
        final QueryColumn first = new QueryColumn().of(
                "col",
                ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, "col", 0, 0)
        );
        final QueryColumn second = new QueryColumn().of(
                "COL",
                ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, "'COL'", 0, 0)
        );

        Assert.assertTrue(model.addField(first));
        Assert.assertFalse(model.addField(second));
        Assert.assertSame(first, model.getAliasToColumnMap().get("col"));
        Assert.assertSame(first, model.getAliasToColumnMap().get("COL"));
        Assert.assertEquals("col", model.getAliasToColumnNameMap().get("col"));
        Assert.assertEquals(1, model.getWildcardColumnNames().size());
        Assert.assertEquals(0, model.getColumnAliasIndex("col"));
    }
}
