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

package io.questdb.test.cutlass;

import io.questdb.cutlass.SelectCacheKey;
import io.questdb.griffin.CompiledQueryImpl;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashSet;

public class SelectCacheKeyTest extends AbstractCairoTest {
    private static final String SQL = "SELECT * FROM t";

    @Test
    public void testBuiltKeyIsTheLastKeyBuilt() {
        final SelectCacheKey key = new SelectCacheKey().of("alice", false);
        Assert.assertNull(key.builtKey());
        final CharSequence selectKey = key.key(SQL);
        Assert.assertSame(selectKey, key.builtKey());
        Assert.assertEquals("\u00005:alice" + SQL, key.builtKey().toString());
        Assert.assertSame(SQL, key.insertKey(SQL));
        Assert.assertSame(SQL, key.builtKey());
        final CharSequence keyWithVariables = key.key(SQL, "@a := 1");
        Assert.assertSame(keyWithVariables, key.builtKey());
        Assert.assertEquals("\u0000V7:@a := 15:alice" + SQL, key.builtKey().toString());
        // a key that takes a scope and a planner, those of another key, or none, holds no key built before
        key.of("alice", false);
        Assert.assertNull(key.builtKey());
        key.key(SQL);
        key.copyOf(new SelectCacheKey().of("alice", false));
        Assert.assertNull(key.builtKey());
        key.key(SQL);
        key.clear();
        Assert.assertNull(key.builtKey());
    }

    @Test
    public void testClearKeysTheSharedScopeOfTheNewPlanner() {
        final SelectCacheKey key = new SelectCacheKey().of("alice", true);
        key.clear();
        Assert.assertSame(SQL, key.key(SQL));
        Assert.assertSame(SQL, key.insertKey(SQL));
    }

    @Test
    public void testCompileByTheLookupPlannerKeepsTheBuiltKey() throws Exception {
        assertMemoryLeak(() -> {
            final SelectCacheKey key = new SelectCacheKey().of("alice", false);
            final CharSequence lookupKey = key.key(SQL);
            key.ofCompiled(new CompiledQueryImpl(engine, true));
            Assert.assertSame(lookupKey, key.builtKey());
            Assert.assertEquals("\u00005:alice" + SQL, key.key(SQL).toString());

            final CharSequence legacyLookupKey = key.of("alice", true).key(SQL);
            key.ofCompiled(new CompiledQueryImpl(engine, false));
            Assert.assertSame(legacyLookupKey, key.builtKey());
            Assert.assertEquals("\u00015:alice" + SQL, key.key(SQL).toString());
        });
    }

    @Test
    public void testCompileByTheOtherPlannerMovesTheKey() throws Exception {
        // a reload flips the planner between the lookup and the compile, and the statement returns to the key of the
        // planner that compiled it, which the key the lookup built does not reach
        assertMemoryLeak(() -> {
            final SelectCacheKey key = new SelectCacheKey().of((CharSequence) null, false);
            Assert.assertSame(SQL, key.key(SQL));
            key.ofCompiled(new CompiledQueryImpl(engine, false));
            Assert.assertNull(key.builtKey());
            Assert.assertEquals("\u0001-" + SQL, key.key(SQL).toString());
            Assert.assertEquals("\u0001-" + SQL, key.insertKey(SQL).toString());

            key.of("alice", true).key(SQL, "@a := 1");
            key.ofCompiled(new CompiledQueryImpl(engine, true));
            Assert.assertNull(key.builtKey());
            Assert.assertEquals("\u0000V7:@a := 15:alice" + SQL, key.key(SQL, "@a := 1").toString());
            Assert.assertSame(SQL, key.insertKey(SQL));
        });
    }

    @Test
    public void testCopyOfTakesScopeAndPlanner() {
        final SelectCacheKey key = new SelectCacheKey().of("bob", false);
        key.copyOf(new SelectCacheKey().of("alice", true));
        Assert.assertEquals("\u00015:alice" + SQL, key.key(SQL).toString());
    }

    @Test
    public void testInsertKeyCarriesThePlannerButNoScope() {
        Assert.assertEquals("\u0001-" + SQL, new SelectCacheKey().of("alice", true).insertKey(SQL).toString());
        Assert.assertSame(SQL, new SelectCacheKey().of("alice", false).insertKey(SQL));
    }

    @Test
    public void testLegacyPlannerQualifiesTheKey() {
        // a factory one planner compiled never reaches a query the other plans, in any scope
        Assert.assertEquals("\u0001-" + SQL, new SelectCacheKey().of((CharSequence) null, true).key(SQL).toString());
        Assert.assertEquals("\u00015:alice" + SQL, new SelectCacheKey().of("alice", true).key(SQL).toString());
        Assert.assertEquals("\u00005:alice" + SQL, new SelectCacheKey().of("alice", false).key(SQL).toString());
    }

    @Test
    public void testLegacyPlannerQualifiesTheKeyWithVariables() {
        // a factory one planner compiled with the client's variables never reaches a query the other plans
        Assert.assertEquals("\u0001V7:@a := 1-" + SQL, new SelectCacheKey().of((CharSequence) null, true).key(SQL, "@a := 1").toString());
        Assert.assertEquals("\u0001V7:@a := 15:alice" + SQL, new SelectCacheKey().of("alice", true).key(SQL, "@a := 1").toString());
        Assert.assertEquals("\u0000V7:@a := 1-" + SQL, new SelectCacheKey().of((CharSequence) null, false).key(SQL, "@a := 1").toString());
        // without variables, the legacy key is the one of the SQL text alone
        Assert.assertEquals("\u0001-" + SQL, new SelectCacheKey().of((CharSequence) null, true).key(SQL, "").toString());
    }

    @Test
    public void testLegacyPlannerSharedScopeCannotSpellAScopedKey() {
        // the shared scope is a '-', which no scope length starts with
        final String shared = new SelectCacheKey().of((CharSequence) null, true).key("1:aSELECT 1").toString();
        final String scoped = new SelectCacheKey().of("a", true).key("SELECT 1").toString();
        Assert.assertNotEquals(shared, scoped);
    }

    @Test
    public void testEnginesAndScopesHaveDistinctKeys() {
        HashSet<String> keys = new HashSet<>();
        for (QueryEngine engine : QueryEngine.values()) {
            for (String scope : new String[]{null, "", "batch1:x", "0:"}) {
                Assert.assertTrue(keys.add(SelectCacheKey.of(engine, scope, "select 1", new StringSink()).toString()));
            }
        }
    }

    @Test
    public void testNullScopeKeyIsTheSqlText() {
        // the shared scope keeps the cache keyed by the SQL text alone, as it was before scopes
        Assert.assertSame(SQL, SelectCacheKey.of(QueryEngine.LEGACY, null, SQL, new StringSink()));
        Assert.assertSame(SQL, new SelectCacheKey().of((CharSequence) null, false).key(SQL));
        // an empty text included
        Assert.assertSame("", new SelectCacheKey().of((CharSequence) null, false).key(""));
    }

    @Test
    public void testPageFrameReadQualifiesTheKey() {
        // a plan compiled for a consumer of the page frames of its scan serves no other request, nor another plan it
        final HashSet<String> keys = new HashSet<>();
        for (QueryEngine engine : QueryEngine.values()) {
            for (String scope : new String[]{null, "alice"}) {
                for (boolean isPageFrameRead : new boolean[]{false, true}) {
                    Assert.assertTrue(keys.add(SelectCacheKey.of(engine, scope, SQL, isPageFrameRead, new StringSink()).toString()));
                }
                Assert.assertEquals(
                        SelectCacheKey.of(engine, scope, SQL, new StringSink()).toString(),
                        SelectCacheKey.of(engine, scope, SQL, false, new StringSink()).toString()
                );
            }
        }
    }

    @Test
    public void testScopeAndSqlTextCannotSpellAnotherKey() {
        // the scope is length-prefixed, so moving characters between scope and SQL text changes the key
        final String keyA = new SelectCacheKey().of("ab", false).key("c").toString();
        final String keyB = new SelectCacheKey().of("a", false).key("bc").toString();
        Assert.assertNotEquals(keyA, keyB);
        // a qualified key starts with a NUL, and the scope's length follows it
        Assert.assertEquals('\u0000', keyA.charAt(0));
        Assert.assertEquals('2', keyA.charAt(1));
    }

    @Test
    public void testScopeQualifiesTheKey() {
        final SelectCacheKey key = new SelectCacheKey();
        final String keyA = key.of("alice", false).key(SQL).toString();
        final String keyB = key.of("bob", false).key(SQL).toString();
        Assert.assertNotEquals(keyA, keyB);
        Assert.assertNotEquals(SQL, keyA);
        Assert.assertEquals(keyA, key.of("alice", false).key(SQL).toString());
    }

    @Test
    public void testSqlTextStartingWithSohCannotSpellALegacyPlannerKey() {
        // A SOH starts the keys of the legacy planner, and an HTTP client can send a SQL text that
        // starts with one. The text takes the long form of the key, so it never reaches a factory
        // the legacy planner compiled for another text.
        final String text = "\u0001-" + SQL;
        Assert.assertEquals("\u0001-" + SQL, new SelectCacheKey().of((CharSequence) null, true).key(SQL).toString());
        Assert.assertEquals("\u0000-" + text, new SelectCacheKey().of((CharSequence) null, false).key(text).toString());
        Assert.assertEquals("\u0000-" + text, new SelectCacheKey().of((CharSequence) null, false).insertKey(text).toString());
        Assert.assertEquals("\u0000V7:@a := 1-" + text, new SelectCacheKey().of((CharSequence) null, false).key(text, "@a := 1").toString());
    }

    @Test
    public void testSqlTextStartingWithNulCannotSpellAnotherKey() {
        // An HTTP client can send a SQL text that starts with a NUL, the character the other keys
        // start with. Its key in the shared scope spells neither a scoped key nor the key of a
        // text with variables.
        Assert.assertNotEquals(
                key("s", "c").toString(),
                key(null, "\u00001:sc").toString()
        );
        Assert.assertNotEquals(
                key(null, "c", "@a := 1").toString(),
                key(null, "\u0000V7:@a := 1-c").toString()
        );
        Assert.assertNotEquals(
                key("s", "c", "@a := 1").toString(),
                key(null, "\u0000V7:@a := 11:sc").toString()
        );
        // nor the key of another such text
        Assert.assertNotEquals(
                key(null, "\u0000a").toString(),
                key(null, "\u0000\u0000a").toString()
        );
        Assert.assertNotEquals(
                key(null, "\u0000a").toString(),
                key(null, "\u0000b").toString()
        );
        // without variables, the text takes the same key from either method, and a scope qualifies it
        Assert.assertEquals(
                key(null, "\u0000a").toString(),
                key(null, "\u0000a", "").toString()
        );
        Assert.assertNotEquals(
                key("s", "\u0000a").toString(),
                key(null, "\u0000a").toString()
        );
    }

    @Test
    public void testVariablesCannotSpellAnotherKey() {
        // moving characters between the variables, the scope and the SQL text changes the key
        final String keyA = key("s", "c", "@a := 1").toString();
        final String keyB = key("s", "1c", "@a := ").toString();
        final String keyC = key(null, "c", "@a := 1").toString();
        final String keyD = key(null, "1c", "@a := ").toString();
        Assert.assertNotEquals(keyA, keyB);
        Assert.assertNotEquals(keyC, keyD);
        Assert.assertNotEquals(keyA, keyC);
        // Variables that end with what follows them in another key: only the variables' length
        // tells these apart. Unscoped, "@a := 1-" + "-" + "c" against "@a := 1" + "-" + "-c";
        // scoped, "@a := 11:s" + "1:s" + "c" against "@a := 1" + "1:s" + "1:sc".
        Assert.assertNotEquals(
                key(null, "c", "@a := 1-").toString(),
                key(null, "-c", "@a := 1").toString()
        );
        Assert.assertNotEquals(
                key("s", "c", "@a := 11:s").toString(),
                key("s", "1:sc", "@a := 1").toString()
        );
        // A scope that ends with what follows it in another key: only the scope's length tells
        // these apart, "ab" + "c" against "a" + "bc".
        Assert.assertNotEquals(
                key("ab", "c", "@a := 1").toString(),
                key("a", "bc", "@a := 1").toString()
        );
        // A SQL text that starts with what a scope writes to another key: only the '-' that
        // marks the shared scope tells these apart, "-" + "1:sc" against "1:s" + "c".
        Assert.assertNotEquals(
                key(null, "1:sc", "@a := 1").toString(),
                key("s", "c", "@a := 1").toString()
        );
        // a key with variables starts with a NUL and a 'V'; a scoped key without them starts with
        // a NUL and the scope's length, even when the scope starts with a 'V'
        Assert.assertEquals('\u0000', keyA.charAt(0));
        Assert.assertEquals('V', keyA.charAt(1));
        Assert.assertEquals("\u00002:Vxc", key("Vx", "c").toString());
    }

    @Test
    public void testVariablesQualifyTheKey() {
        final String sql = "SELECT * FROM t WHERE v > @a";
        final String keyA = key(null, sql, "@a := 1").toString();
        final String keyB = key(null, sql, "@a := 2").toString();
        Assert.assertNotEquals(keyA, keyB);
        Assert.assertNotEquals(sql, keyA);
        // the same text with the same values takes the same key again, which is the key the cache
        // finds the compiled query by
        Assert.assertEquals(keyA, key(null, sql, "@a := 1").toString());
        Assert.assertEquals(
                key("alice", sql, "@a := 1").toString(),
                key("alice", sql, "@a := 1").toString()
        );
        // without variables, the key is the one of the SQL text alone
        Assert.assertSame(sql, key(null, sql, ""));
        Assert.assertEquals(
                key("alice", sql).toString(),
                key("alice", sql, "").toString()
        );
        Assert.assertNotEquals(
                key("alice", sql, "@a := 1").toString(),
                key("bob", sql, "@a := 1").toString()
        );
    }

    private static CharSequence key(String scope, String sqlText) {
        return new SelectCacheKey().of(scope, false).key(sqlText);
    }

    private static CharSequence key(String scope, String sqlText, String variables) {
        return new SelectCacheKey().of(scope, false).key(sqlText, variables);
    }
}
