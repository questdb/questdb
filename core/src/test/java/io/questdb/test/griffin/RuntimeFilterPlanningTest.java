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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.CompositeGroup;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.Condition;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.ConsumerTarget;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.Placement;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.RuntimeFilterPlan;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive optimiser tests for {@code RuntimeFilterPlanning} and {@link RuntimeFilterCatalog} across the full
 * pushdown legality matrix: build sides, join kinds, pass-through operators, lossless widening casts, hard barriers,
 * transitive and snowflake pushdown, composite-key grouping, leaf scan capabilities, and subqueries.
 */
public class RuntimeFilterPlanningTest extends AbstractBatchPlanTest {

    @Test
    public void testAggregatePushdown() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // Grouping key passes through AggregatePlan to ScanPlan(fact)
            inspectCatalog(
                    "SELECT /*+ leading(g d) runtime_filter */ g.k, g.c, d.name"
                            + " FROM (SELECT k, count(*) c FROM fact GROUP BY k) g"
                            + " JOIN dim d ON g.k = d.k ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );

            // Non-grouping aggregate output stops ABOVE AggregatePlan
            inspectCatalog(
                    "SELECT /*+ leading(g d) runtime_filter */ g.g, g.mk, d.name"
                            + " FROM (SELECT g, max(k) mk FROM fact GROUP BY g) g"
                            + " JOIN dim d ON g.mk = d.k ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof AggregatePlan);
                    }
            );

            // ROLLUP / CUBE / GROUPING SETS where k is absent from at least one grouping set stops ABOVE AggregatePlan
            for (String grouping : new String[]{
                    "GROUP BY ROLLUP (k, g)",
                    "GROUP BY CUBE (k, g)",
                    "GROUP BY GROUPING SETS ((k), (g))"
            }) {
                inspectCatalog(
                        "SELECT /*+ leading(g d) runtime_filter */ g.k, g.g, g.c, d.name"
                                + " FROM (SELECT k, g, count(*) c FROM fact " + grouping + ") g"
                                + " JOIN dim d ON g.k = d.k ORDER BY 1, 2, 3, 4",
                        false,
                        catalog -> {
                            Assert.assertEquals(1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                            Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof AggregatePlan);
                        }
                );
            }

            // GROUPING SETS where k is present in EVERY grouping set passes through to ScanPlan(fact)
            inspectCatalog(
                    "SELECT /*+ leading(g d) runtime_filter */ g.k, g.g, g.c, d.name"
                            + " FROM (SELECT k, g, count(*) c FROM fact GROUP BY GROUPING SETS ((k, g), (k))) g"
                            + " JOIN dim d ON g.k = d.k ORDER BY 1, 2, 3, 4",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );

            // Fallible aggregate expression stops ABOVE AggregatePlan
            inspectCatalog(
                    "SELECT /*+ leading(g d) runtime_filter */ g.k, g.s, d.name"
                            + " FROM (SELECT k, sum(1.0m / (dc + 1.0m)) s FROM fact WHERE dc IS NOT NULL GROUP BY k) g"
                            + " JOIN dim d ON g.k = d.k ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof AggregatePlan);
                    }
            );

            // Fallible aggregate accumulate/finish functions stop ABOVE AggregatePlan (using native DECIMAL(60, 2) without a cast)
            execute("CREATE TABLE dec60_fact AS (SELECT id, k, i, dc::DECIMAL(60, 2) dc60, ts FROM fact WHERE dc IS NOT NULL AND i >= 0) TIMESTAMP(ts) PARTITION BY DAY");
            for (String aggExpr : new String[]{
                    "sum(dc60)",
                    "avg(dc60)",
                    "approx_percentile(i, 0.5)",
                    "approx_median(i)"
            }) {
                inspectCatalog(
                        "SELECT /*+ leading(g d) runtime_filter */ g.k, g.a, d.name"
                                + " FROM (SELECT k, " + aggExpr + " a FROM dec60_fact GROUP BY k) g"
                                + " JOIN dim d ON g.k = d.k ORDER BY 1, 2, 3",
                        false,
                        catalog -> {
                            Assert.assertEquals(aggExpr, 1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(aggExpr, Placement.ABOVE_OPERATOR, target.getPlacement());
                            Assert.assertTrue(aggExpr + " -> " + target.getTargetPlan(), target.getTargetPlan() instanceof AggregatePlan);
                        }
                );
            }
        });
    }

    @Test
    public void testBasicInnerJoinBuildSidesAndSmallerDualAttachment() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // 1. Fixed SLAVE build (filter on fact disables BuildSide.SMALLER)
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0 ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        Assert.assertEquals(0, catalog.getCompositeGroupCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(1, rf.getId());
                        Assert.assertEquals(Condition.ALWAYS, rf.getCondition());
                        Assert.assertEquals("rf#1", labelOf(rf));
                        Assert.assertEquals("rf#1", rf.getLabel());
                        Assert.assertEquals(1, rf.getProducerStepPosition());
                        Assert.assertEquals(0, rf.getKeyIndex());
                        Assert.assertNotNull(rf.getProducerJoin());
                        Assert.assertTrue(rf.getBuildColumnId() >= 0);
                        Assert.assertTrue(rf.getProbeColumnId() >= 0);
                        Assert.assertEquals(ColumnType.INT, rf.getBuildColumnType());
                        Assert.assertEquals(ColumnType.INT, rf.getProbeColumnType());
                        Assert.assertTrue(rf.isNullEqual());
                        Assert.assertEquals(1, rf.getTargetCount());
                        Assert.assertEquals(1, rf.getTargets().size());
                        Assert.assertEquals(1, catalog.getFilters().size());
                        final ConsumerTarget target = rf.getTarget(0);
                        Assert.assertSame(rf, target.getFilter());
                        Assert.assertEquals(ColumnType.INT, target.getTargetColumnType());
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                        Assert.assertFalse(target.canPrunePartitions());
                        Assert.assertTrue(target.canPruneRowGroups());
                        Assert.assertTrue(target.canLateFilter());
                        Assert.assertFalse(target.isWidenedCast());
                        Assert.assertTrue(catalog.hasProducerFilters(rf.getProducerStep()));
                        Assert.assertSame(rf, catalog.getProducerFilters(rf.getProducerStep()).getQuick(0));
                        Assert.assertTrue(catalog.hasTargetsFor(target.getTargetPlan()));
                        Assert.assertSame(target, catalog.getTargetsFor(target.getTargetPlan()).getQuick(0));
                    }
            );

            // 2. Fixed MASTER build: leading(d f) builds MASTER when fact is unfiltered? Use filter on d so SMALLER is off and d builds MASTER via leading(f d) reversed
            inspectCatalog(
                    "SELECT /*+ leading((d) f) runtime_filter */ f.id, d.name FROM dim d JOIN fact f ON d.k = f.k WHERE d.w IS NOT NULL ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(Condition.ALWAYS, rf.getCondition());
                        final ConsumerTarget target = rf.getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        // Step 0 is dim (filtered, smaller?); verify target matches probe scan of the chosen build side
                        final String expectedProbe = rf.getProducerStep().getBuildSide() == BuildSide.MASTER ? "fact" : "dim";
                        assertScanTable(target.getTargetPlan(), expectedProbe);
                    }
            );

            // 3. Dynamic BuildSide.SMALLER (ScanPlan joined with read_parquet FunctionSourcePlan: master supports random access,
            // both sides report rows, and no static BuildSideRule bounds FunctionSourcePlan -> BuildSide.SMALLER):
            // produces paired rf#1a (IF_SLAVE_BUILT -> fact) and rf#1b (IF_MASTER_BUILT -> read_parquet)
            final String savedInputRoot = inputRoot;
            inputRoot = root;
            try {
                writeParquetTable("pq_smaller", "SELECT (x % 7)::INT k, (x % 3)::INT g, x v FROM long_sequence(50)", "rf_smaller.parquet");
                final String smallerFrom = " FROM fact f JOIN read_parquet('rf_smaller.parquet') p ON f.k = p.k";
                inspectCatalog(
                        "SELECT /*+ runtime_filter */ f.id, p.v" + smallerFrom + " ORDER BY 1, 2",
                        true,
                        catalog -> {
                            Assert.assertEquals(2, catalog.getFilterCount());
                            final RuntimeFilterPlan rfA = catalog.getFilter(0);
                            final RuntimeFilterPlan rfB = catalog.getFilter(1);
                            Assert.assertEquals(1, rfA.getId());
                            Assert.assertEquals(1, rfB.getId());
                            Assert.assertEquals(Condition.IF_SLAVE_BUILT, rfA.getCondition());
                            Assert.assertEquals(Condition.IF_MASTER_BUILT, rfB.getCondition());
                            Assert.assertEquals("rf#1a", rfA.getLabel());
                            Assert.assertEquals("rf#1b", rfB.getLabel());
                            Assert.assertEquals("rf#1a", labelOf(rfA));
                            Assert.assertEquals("rf#1b", labelOf(rfB));
                            Assert.assertEquals(1, rfA.getTargetCount());
                            Assert.assertEquals(1, rfB.getTargetCount());
                            assertScanTable(rfA.getTarget(0).getTargetPlan(), "fact");
                            Assert.assertTrue(rfB.getTarget(0).getTargetPlan() instanceof FunctionSourcePlan);
                            Assert.assertEquals(Placement.LEAF_SCAN, rfB.getTarget(0).getPlacement());
                        }
                );

                // 4. Directed hint restricts BuildSide.SMALLER to only one direction
                inspectCatalog(
                        "SELECT /*+ runtime_filter((p f)) */ f.id, p.v" + smallerFrom + " ORDER BY 1, 2",
                        true,
                        catalog -> {
                            Assert.assertEquals(1, catalog.getFilterCount());
                            final RuntimeFilterPlan rf = catalog.getFilter(0);
                            Assert.assertEquals(Condition.IF_SLAVE_BUILT, rf.getCondition());
                            Assert.assertEquals("rf#1a", labelOf(rf));
                            assertScanTable(rf.getTarget(0).getTargetPlan(), "fact");
                        }
                );
                inspectCatalog(
                        "SELECT /*+ runtime_filter((f p)) */ f.id, p.v" + smallerFrom + " ORDER BY 1, 2",
                        true,
                        catalog -> {
                            Assert.assertEquals(1, catalog.getFilterCount());
                            final RuntimeFilterPlan rf = catalog.getFilter(0);
                            Assert.assertEquals(Condition.IF_MASTER_BUILT, rf.getCondition());
                            Assert.assertEquals("rf#1b", labelOf(rf));
                            Assert.assertTrue(rf.getTarget(0).getTargetPlan() instanceof FunctionSourcePlan);
                        }
                );
            } finally {
                inputRoot = savedInputRoot;
            }
        });
    }

    @Test
    public void testCompositeKeyGrouping() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // 1. Two keys from same join step landing on same (ScanPlan(fact), LEAF_SCAN) form 1 CompositeGroup
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name"
                            + " FROM fact f JOIN dim d ON f.k = d.k AND f.g = d.w WHERE f.id > 0 ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        Assert.assertEquals(1, catalog.getCompositeGroupCount());
                        Assert.assertEquals(1, catalog.getCompositeGroups().size());
                        final CompositeGroup group = catalog.getCompositeGroup(0);
                        Assert.assertEquals(1, group.getId());
                        Assert.assertEquals(2, group.size());
                        Assert.assertEquals(2, group.getFilters().size());
                        Assert.assertEquals(2, group.getTargets().size());
                        Assert.assertNotNull(group.getProducerJoin());
                        Assert.assertNotNull(group.getProducerStep());
                        Assert.assertEquals(Condition.ALWAYS, group.getCondition());
                        Assert.assertEquals(Placement.LEAF_SCAN, group.getPlacement());
                        assertScanTable(group.getTargetPlan(), "fact");
                        Assert.assertNotNull(catalog.getCompositeGroupsFor(group.getTargetPlan()));
                        Assert.assertEquals(1, catalog.getCompositeGroupsFor(group.getTargetPlan()).size());
                    }
            );

            // 2. Mixed placements (one LEAF_SCAN on ScanPlan, one ABOVE_OPERATOR on ProjectPlan) form 0 CompositeGroups
            inspectCatalog(
                    "SELECT /*+ leading(p d) runtime_filter */ p.id, d.name"
                            + " FROM (SELECT id, k, g + 1 g1 FROM fact WHERE id > 0) p"
                            + " JOIN dim d ON p.k = d.k AND p.g1 = d.w ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        Assert.assertEquals(0, catalog.getCompositeGroupCount());
                        int leafCount = 0;
                        int aboveCount = 0;
                        for (int i = 0; i < catalog.getFilterCount(); i++) {
                            final Placement pl = catalog.getFilter(i).getTarget(0).getPlacement();
                            if (pl == Placement.LEAF_SCAN) {
                                leafCount++;
                            } else {
                                aboveCount++;
                            }
                        }
                        Assert.assertEquals(1, leafCount);
                        Assert.assertEquals(1, aboveCount);
                    }
            );

            // 3. UNION ALL with 2 keys forms 2 CompositeGroups (one on each branch ScanPlan)
            inspectCatalog(
                    "SELECT /*+ leading(u d) runtime_filter */ u.id, d.name"
                            + " FROM (SELECT id, k, g FROM fact WHERE id < 50 UNION ALL SELECT id, k, g FROM fact WHERE id > 250) u"
                            + " JOIN dim d ON u.k = d.k AND u.g = d.w ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        Assert.assertEquals(2, catalog.getCompositeGroupCount());
                        Assert.assertNotSame(catalog.getCompositeGroup(0).getTargetPlan(), catalog.getCompositeGroup(1).getTargetPlan());
                        Assert.assertEquals(2, catalog.getCompositeGroup(0).size());
                        Assert.assertEquals(2, catalog.getCompositeGroup(1).size());
                    }
            );

            // 4. BuildSide.SMALLER with 2 keys forms 4 RuntimeFilterPlans (rf#1a, rf#2a, rf#1b, rf#2b) and 2 CompositeGroups
            final String savedInputRoot = inputRoot;
            inputRoot = root;
            try {
                writeParquetTable("pq_comp", "SELECT (x % 7)::INT k, (x % 3)::INT g, x v FROM long_sequence(50)", "rf_comp.parquet");
                inspectCatalog(
                        "SELECT /*+ runtime_filter */ f.id, p.v"
                                + " FROM fact f JOIN read_parquet('rf_comp.parquet') p"
                                + " ON f.k = p.k AND f.g = p.g ORDER BY 1, 2",
                        true,
                        catalog -> {
                            Assert.assertEquals(4, catalog.getFilterCount());
                            Assert.assertEquals(2, catalog.getCompositeGroupCount());
                            Assert.assertEquals("rf#1a", labelOf(catalog.getFilter(0)));
                            Assert.assertEquals("rf#2a", labelOf(catalog.getFilter(1)));
                            Assert.assertEquals("rf#1b", labelOf(catalog.getFilter(2)));
                            Assert.assertEquals("rf#2b", labelOf(catalog.getFilter(3)));
                            Assert.assertEquals(Condition.IF_SLAVE_BUILT, catalog.getCompositeGroup(0).getCondition());
                            Assert.assertEquals(Condition.IF_MASTER_BUILT, catalog.getCompositeGroup(1).getCondition());
                            assertScanTable(catalog.getCompositeGroup(0).getTargetPlan(), "fact");
                            Assert.assertTrue(catalog.getCompositeGroup(1).getTargetPlan() instanceof FunctionSourcePlan);
                        }
                );
            } finally {
                inputRoot = savedInputRoot;
            }
        });
    }

    @Test
    public void testFilterSortDistinctAndObservedBarriers() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // 1. Infallible FilterPlan passes through to ScanPlan
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.g = 1 ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );

            // 2. Fallible predicate stops with Placement.ABOVE_OPERATOR (either on FilterPlan or ScanPlan residual)
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k"
                            + " WHERE f.dc IS NOT NULL AND 1.0m / (f.dc + 1.0m) > 0 ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertFalse(target.canLateFilter());
                        Assert.assertFalse(target.canPruneRowGroups());
                        Assert.assertTrue(target.getTargetPlan() instanceof FilterPlan || target.getTargetPlan() instanceof ScanPlan);
                    }
            );

            // 3. Random predicate on probe table stops with Placement.ABOVE_OPERATOR
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > rnd_int(0, 10, 0)",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, catalog.getFilter(0).getTarget(0).getPlacement());
                    }
            );

            // 4. Observed HostFunctionFactory stops with Placement.ABOVE_OPERATOR
            final AtomicInteger calls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "rf_obs_filter(I)";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) {
                    final Function arg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            calls.incrementAndGet();
                            return arg.getInt(rec) > 0;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("rf_obs_filter", descriptors);
            try {
                inspectCatalog(
                        "SELECT /*+ leading(g d) runtime_filter */ g.id, d.name"
                                + " FROM (SELECT f.id, f.k FROM fact f WHERE rf_obs_filter(f.id)) g"
                                + " JOIN dim d ON g.k = d.k ORDER BY 1, 2",
                        true,
                        catalog -> {
                            Assert.assertEquals(1, catalog.getFilterCount());
                            Assert.assertEquals(Placement.ABOVE_OPERATOR, catalog.getFilter(0).getTarget(0).getPlacement());
                        }
                );
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("rf_obs_filter");
            }

            // 5. SortPlan (without LIMIT) passes through to ScanPlan
            inspectCatalog(
                    "SELECT /*+ leading(s d) runtime_filter */ s.id, d.name"
                            + " FROM (SELECT id, k FROM fact WHERE id > 0 ORDER BY id DESC) s"
                            + " JOIN dim d ON s.k = d.k ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );

            // 6. DistinctPlan (SELECT DISTINCT over designated timestamp keeps DistinctPlan) passes through to ScanPlan
            inspectCatalog(
                    "SELECT /*+ leading(s d) runtime_filter */ s.k, s.ts, d.name"
                            + " FROM (SELECT DISTINCT k, ts FROM fact WHERE id > 0) s"
                            + " JOIN dim d ON s.k = d.k ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );
        });
    }

    @Test
    public void testHardBarriersLimitSampleByFillSharedReadAndTimeJoins() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            execute("CREATE TABLE quotes (ts TIMESTAMP, k INT, p DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO quotes VALUES (0, 0, 1.5), (600_000_000, 1, 2.5), (1_200_000_000, 2, 3.5)");

            // 1. LimitPlan barrier
            inspectCatalog(
                    "SELECT /*+ leading(g d) runtime_filter */ g.id, d.name"
                            + " FROM (SELECT id, k FROM fact ORDER BY id LIMIT 40) g"
                            + " JOIN dim d ON g.k = d.k ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof LimitPlan);
                    }
            );

            // 2. SampleByPlan barrier (with keyed SAMPLE BY)
            inspectCatalog(
                    "SELECT /*+ leading(g d) runtime_filter */ g.ts, g.k, g.c, d.name"
                            + " FROM (SELECT ts, k, count() c FROM fact SAMPLE BY 1h) g"
                            + " JOIN dim d ON g.k = d.k ORDER BY 1, 2, 3, 4",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        // SampleByLowering may lower SAMPLE BY to AggregatePlan (bucketKeyIndex >= 0) or SampleByPlan
                        Assert.assertTrue(target.getTargetPlan().toString(),
                                target.getTargetPlan() instanceof SampleByPlan || target.getTargetPlan() instanceof AggregatePlan);
                    }
            );

            // 3. FillPlan barrier
            inspectCatalog(
                    "SELECT /*+ leading(g d) runtime_filter */ g.ts, g.k, g.c, d.name"
                            + " FROM (SELECT ts, k, count() c FROM fact SAMPLE BY 1h FILL(NULL)) g"
                            + " JOIN dim d ON g.k = d.k ORDER BY 1, 2, 3, 4",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof FillPlan);
                    }
            );

            // 4. SharedReadPlan (CTE referenced twice in self-join): never pushes inside shared producer!
            inspectCatalog(
                    "WITH c AS (SELECT k, count(*) n FROM fact GROUP BY k)"
                            + " SELECT /*+ leading(c1 c2) runtime_filter */ c1.k, c1.n, c2.n"
                            + " FROM c c1 JOIN c c2 ON c1.k = c2.k WHERE c1.n > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertFalse("must not push into shared producer scan", target.getTargetPlan() instanceof ScanPlan);
                        Assert.assertTrue(target.getTargetPlan().toString(),
                                target.getTargetPlan() instanceof SharedReadPlan || target.getTargetPlan() instanceof AggregatePlan);
                    }
            );

            // 5. WindowJoinPlan: master key passes through to ScanPlan(fact); aggregate output stops ABOVE WindowJoinPlan
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.s, d.name"
                            + " FROM (SELECT f.id, f.k, sum(q.p) s FROM fact f WINDOW JOIN quotes q ON f.k = q.k RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );
            // WindowJoinPlan: joining directly on LONG count(q.p) reaches WindowJoinPlan itself as ABOVE_OPERATOR barrier
            inspectCatalog(
                    "SELECT /*+ leading(w t) runtime_filter */ w.id, w.c, t.t"
                            + " FROM (SELECT f.id, count(q.p) c FROM fact f WINDOW JOIN quotes q ON f.k = q.k RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING) w"
                            + " JOIN tag t ON w.c = t.p ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof WindowJoinPlan);
                    }
            );
            // WindowJoinPlan with fallible step filter stops ABOVE WindowJoinPlan even on master column k
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.s, d.name"
                            + " FROM (SELECT f.id, f.k, sum(q.p) s FROM fact f WINDOW JOIN quotes q ON f.k = q.k AND 1.0m / (f.dc + 1.0m) > 0"
                            + " RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING WHERE f.dc IS NOT NULL) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof WindowJoinPlan);
                    }
            );
            // WindowJoinPlan: fallible aggregate (approx_percentile and native DECIMAL(60, 2) sum/avg) stops ABOVE WindowJoinPlan
            execute("CREATE TABLE dec_quotes (ts TIMESTAMP, k INT, i INT, dc60 DECIMAL(60, 2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO dec_quotes VALUES (0, 0, 10, 1.50m), (600_000_000, 1, 20, 2.50m), (1_200_000_000, 2, 30, 3.50m)");
            for (String wjAgg : new String[]{"approx_percentile(q.i, 0.5)", "sum(q.dc60)", "avg(q.dc60)"}) {
                inspectCatalog(
                        "SELECT /*+ leading(w d) runtime_filter */ w.id, w.a, d.name"
                                + " FROM (SELECT f.id, f.k, " + wjAgg + " a FROM fact f WINDOW JOIN dec_quotes q ON f.k = q.k"
                                + " RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING) w"
                                + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                        false,
                        catalog -> {
                            Assert.assertEquals(wjAgg, 1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(wjAgg, Placement.ABOVE_OPERATOR, target.getPlacement());
                            Assert.assertTrue(wjAgg + " -> " + target.getTargetPlan(), target.getTargetPlan() instanceof WindowJoinPlan);
                        }
                );
            }
            // WindowJoinPlan: fallible slave filter stops ABOVE WindowJoinPlan even with an infallible aggregate
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.c, d.name"
                            + " FROM (SELECT f.id, f.k, count(q.dc60) c FROM fact f WINDOW JOIN"
                            + " (SELECT ts, k, dc60 FROM dec_quotes WHERE 1.0m / (dc60 + 1.0m) > 0) q ON f.k = q.k"
                            + " RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof WindowJoinPlan);
                    }
            );
            // WindowJoinPlan: statically empty (WHERE false) produces 0 filters
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.s, d.name"
                            + " FROM (SELECT f.id, f.k, sum(q.p) s FROM fact f WINDOW JOIN quotes q ON f.k = q.k"
                            + " RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING WHERE false) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                    false,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );

            // 6. HorizonJoinPlan: master key passes through when non-fallible; aggregate output and fallible slave filter stop ABOVE HorizonJoinPlan
            inspectCatalog(
                    "SELECT /*+ leading(h d) runtime_filter */ h.k, h.avg_p, d.name"
                            + " FROM (SELECT f.k, avg(q.p) avg_p FROM fact f HORIZON JOIN quotes q ON (k) LIST (0s, 60s) AS h GROUP BY f.k) h"
                            + " JOIN dim d ON h.k = d.k ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );
            inspectCatalog(
                    "SELECT /*+ leading(h t) runtime_filter */ h.offset, h.c, t.t"
                            + " FROM (SELECT h.offset, count(q.p) c FROM fact f HORIZON JOIN quotes q ON (k) LIST (0s, 60s) AS h GROUP BY h.offset) h"
                            + " JOIN tag t ON h.offset = t.p ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof HorizonJoinPlan);
                    }
            );
            inspectCatalog(
                    "SELECT /*+ leading(h d) runtime_filter */ h.k, h.c, d.name"
                            + " FROM (SELECT f.k, count(q.dc60) c FROM fact f HORIZON JOIN"
                            + " (SELECT ts, k, dc60 FROM dec_quotes WHERE 1.0m / (dc60 + 1.0m) > 0) q"
                            + " ON (k) LIST (0s, 60s) AS h GROUP BY f.k) h"
                            + " JOIN dim d ON h.k = d.k ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof HorizonJoinPlan);
                    }
            );

            // 7. Correlated scalar subquery decorrelation (DomainReadPlan) + runtime_filter
            inspectCatalog(
                    "SELECT /*+ runtime_filter */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k"
                            + " WHERE f.i >= (SELECT min(d2.w) FROM dim d2 WHERE d2.k = f.k) ORDER BY 1, 2",
                    false,
                    catalog -> Assert.assertTrue(catalog.getFilterCount() >= 1)
            );
        });
    }

    @Test
    public void testJoinKindsLegality() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // 1. SEMI join (EXISTS): SLAVE build pushes to fact
            inspectCatalog(
                    "SELECT /*+ runtime_filter */ f.id FROM fact f WHERE f.id > 0 AND EXISTS (SELECT 1 FROM dim d WHERE d.k = f.k) ORDER BY f.id",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(JoinKind.SEMI, rf.getProducerStep().getJoinType());
                        Assert.assertEquals(Placement.LEAF_SCAN, rf.getTarget(0).getPlacement());
                        assertScanTable(rf.getTarget(0).getTargetPlan(), "fact");
                    }
            );

            // 2. RIGHT OUTER join: SLAVE build (dim) pushes to master (fact); MASTER build does NOT push
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f RIGHT JOIN dim d ON f.k = d.k WHERE f.id > 0 OR d.k IS NOT NULL ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(JoinKind.RIGHT_OUTER, rf.getProducerStep().getJoinType());
                        Assert.assertEquals(Placement.LEAF_SCAN, rf.getTarget(0).getPlacement());
                        assertScanTable(rf.getTarget(0).getTargetPlan(), "fact");
                    }
            );
            // RIGHT OUTER on unfiltered tables may choose BuildSide.SMALLER, but ONLY IF_SLAVE_BUILT is eligible!
            inspectCatalog(
                    "SELECT /*+ runtime_filter */ f.id, d.name FROM fact f RIGHT JOIN dim d ON f.k = d.k ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(JoinKind.RIGHT_OUTER, rf.getProducerStep().getJoinType());
                        Assert.assertNotEquals(Condition.IF_MASTER_BUILT, rf.getCondition());
                        assertScanTable(rf.getTarget(0).getTargetPlan(), "fact");
                    }
            );

            // 3. LEFT OUTER join: SLAVE build is ineligible; MASTER build (via leading(d f)) pushes f -> d!
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f LEFT JOIN dim d ON f.k = d.k WHERE f.id > 0 ORDER BY 1, 2",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
            inspectCatalog(
                    "SELECT /*+ leading(d f) runtime_filter */ f.id, d.name FROM fact f LEFT JOIN dim d ON f.k = d.k WHERE f.id > 0 ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(JoinKind.LEFT_OUTER, rf.getProducerStep().getJoinType());
                        Assert.assertEquals(BuildSide.MASTER, rf.getProducerStep().getBuildSide());
                        Assert.assertEquals(Condition.ALWAYS, rf.getCondition());
                        assertScanTable(rf.getTarget(0).getTargetPlan(), "dim");
                    }
            );

            // 4. ANTI join (NOT EXISTS): SLAVE build ineligible; MASTER build with infallible step filter eligible; MASTER build with fallible step filter ineligible!
            inspectCatalog(
                    "SELECT /*+ leading(f d@sub) runtime_filter */ f.id FROM fact f WHERE f.id > 0"
                            + " AND NOT EXISTS (SELECT /*+ qb_name(sub) */ 1 FROM dim d WHERE d.k = f.k) ORDER BY f.id",
                    false,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
            inspectCatalog(
                    "SELECT /*+ leading(d@sub f) runtime_filter */ f.id FROM fact f WHERE f.id > 0"
                            + " AND NOT EXISTS (SELECT /*+ qb_name(sub) */ 1 FROM dim d WHERE d.k = f.k AND d.w > f.g) ORDER BY f.id",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(JoinKind.ANTI, rf.getProducerStep().getJoinType());
                        Assert.assertEquals(BuildSide.MASTER, rf.getProducerStep().getBuildSide());
                        assertScanTable(rf.getTarget(0).getTargetPlan(), "dim");
                    }
            );
            inspectCatalog(
                    "SELECT /*+ leading(d@sub f) runtime_filter */ f.id FROM fact f WHERE f.id > 0 AND f.dc IS NOT NULL"
                            + " AND NOT EXISTS (SELECT /*+ qb_name(sub) */ 1 FROM dim d WHERE d.k = f.k AND 1.0m / (f.dc + 1.0m) > d.w) ORDER BY f.id",
                    false,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );

            // 5. Outer join step keyed with NullKeyMatch != null (JoinNullExtension.BY_ON_RESIDUAL) is ineligible
            execute("CREATE TABLE nm_a (id INT, x INT, w INT)");
            execute("CREATE TABLE nm_b (id INT, x INT, k INT)");
            execute("CREATE TABLE nm_c (id INT, k INT)");
            execute("INSERT INTO nm_a VALUES (1, 1, 1), (2, 2, 2)");
            execute("INSERT INTO nm_b VALUES (1, 2, 1), (2, 1, 2)");
            execute("INSERT INTO nm_c VALUES (1, 1), (2, 2)");
            inspectCatalog(
                    "SELECT /*+ leading(a b c) runtime_filter((b a)) */ a.id, b.id, c.id"
                            + " FROM nm_a a RIGHT JOIN nm_b b ON b.x > a.x JOIN nm_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );

            // 6. FULL OUTER and CROSS joins are ineligible
            inspectCatalog(
                    "SELECT /*+ runtime_filter */ f.id, d.name FROM fact f FULL JOIN dim d ON f.k = d.k ORDER BY 1, 2",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
            inspectCatalog(
                    "SELECT /*+ runtime_filter */ f.id, d.name FROM fact f CROSS JOIN dim d WHERE f.id < 5 ORDER BY 1, 2",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );

            // 7. Statically emptied probes: isMasterEmptied (RIGHT JOIN ... AND false) and isSlaveEmptied (LEFT JOIN ... AND false with MASTER build)
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f RIGHT JOIN dim d ON f.k = d.k AND false ORDER BY 1, 2",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
            inspectCatalog(
                    "SELECT /*+ leading(d f) runtime_filter */ f.id, d.name FROM fact f LEFT JOIN dim d ON f.k = d.k AND false ORDER BY 1, 2",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
        });
    }

    @Test
    public void testLeafScanCapabilitiesAndTypes() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            execute("CREATE TABLE dim_types AS ("
                    + " SELECT id, k, g, b, s, i, l, f, d, dc, v, sym, str, ch, u, ip, flag, dt, geo, l256, ts, ts::TIMESTAMP_NS ts_ns"
                    + " FROM fact WHERE id <= 10"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE idx_fact (id INT, k INT, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO idx_fact VALUES (1, 1, 's1', 0), (2, 2, 's2', 600_000_000), (3, 1, 's1', 1_200_000_000)");

            // 1. Designated timestamp key sets canPrunePartitions = true, canPruneRowGroups = true, canLateFilter = true
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.id FROM fact f JOIN dim_types d ON f.ts = d.ts WHERE f.id > 0 ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        Assert.assertTrue(target.canPrunePartitions());
                        Assert.assertTrue(target.canPruneRowGroups());
                        Assert.assertTrue(target.canLateFilter());
                    }
            );

            // 2. All supported non-timestamp types on PAGE_FRAMES scan
            for (String col : new String[]{"b", "s", "i", "l", "f", "d", "dc", "v", "sym", "str", "ch", "u", "ip", "flag", "dt", "geo"}) {
                inspectCatalog(
                        "SELECT /*+ leading(f d) runtime_filter */ f.id, d.id FROM fact f JOIN dim_types d ON f." + col + " = d." + col + " WHERE f.id > 0 ORDER BY 1, 2",
                        true,
                        catalog -> {
                            Assert.assertEquals("col=" + col, 1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals("col=" + col, Placement.LEAF_SCAN, target.getPlacement());
                            Assert.assertFalse("col=" + col, target.canPrunePartitions());
                            Assert.assertTrue("col=" + col, target.canPruneRowGroups());
                            Assert.assertTrue("col=" + col, target.canLateFilter());
                        }
                );
            }

            // 3. LONG256: LEAF_SCAN with canPruneRowGroups = false, canLateFilter = true
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.id FROM fact f JOIN dim_types d ON f.l256 = d.l256 WHERE f.id > 0 ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        Assert.assertFalse(target.canPruneRowGroups());
                        Assert.assertTrue(target.canLateFilter());
                    }
            );

            // 4. Cross-type compatible keys: SYMBOL = VARCHAR, STRING = VARCHAR, TIMESTAMP = TIMESTAMP_NS
            for (String cond : new String[]{"f.sym = d.v", "f.str = d.v", "f.ts = d.ts_ns"}) {
                inspectCatalog(
                        "SELECT /*+ leading(f d) runtime_filter */ f.id, d.id FROM fact f JOIN dim_types d ON " + cond + " WHERE f.id > 0 ORDER BY 1, 2",
                        false,
                        catalog -> {
                            Assert.assertEquals(cond, 1, catalog.getFilterCount());
                            Assert.assertEquals(cond, Placement.LEAF_SCAN, catalog.getFilter(0).getTarget(0).getPlacement());
                        }
                );
            }

            // 5. Indexed SYMBOL scan: skip dead non-timestamp filter, keep partition-pruning designated timestamp filter
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM idx_fact f JOIN dim d ON f.k = d.k WHERE f.sym = 's1' ORDER BY 1, 2",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.id FROM idx_fact f JOIN dim_types d ON f.ts = d.ts WHERE f.sym = 's1' ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        Assert.assertTrue(target.canPrunePartitions());
                        Assert.assertFalse(target.canPruneRowGroups());
                        Assert.assertFalse(target.canLateFilter());
                    }
            );

            // 6. Generic table function (long_sequence): ABOVE_OPERATOR on FunctionSourcePlan
            inspectCatalog(
                    "SELECT /*+ leading(s d) runtime_filter */ s.x, d.name FROM long_sequence(20) s JOIN dim d ON s.x = d.k::LONG ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertFalse(target.canPruneRowGroups());
                        Assert.assertFalse(target.canLateFilter());
                        Assert.assertTrue(target.getTargetPlan() instanceof FunctionSourcePlan);
                    }
            );

            // 7. read_parquet (BatchScanProvider): LEAF_SCAN with canPruneRowGroups = true, canLateFilter = true
            final String savedInputRoot = inputRoot;
            inputRoot = root;
            try {
                execute("CREATE TABLE pq_src AS (SELECT x::INT k, x * 2 v FROM long_sequence(50))");
                try (
                        Path path = new Path();
                        PartitionDescriptor pd = new PartitionDescriptor();
                        TableReader reader = engine.getReader("pq_src")
                ) {
                    path.of(root).concat("rf_test.parquet");
                    PartitionEncoder.populateFromTableReader(reader, pd, 0);
                    PartitionEncoder.encode(pd, path);
                    Assert.assertTrue(Files.exists(path.$()));
                }
                inspectCatalog(
                        "SELECT /*+ leading(p d) runtime_filter */ p.k, p.v, d.name FROM read_parquet('rf_test.parquet') p JOIN dim d ON p.k = d.k ORDER BY 1, 2, 3",
                        true,
                        catalog -> {
                            Assert.assertEquals(1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                            Assert.assertFalse(target.canPrunePartitions());
                            Assert.assertTrue(target.canPruneRowGroups());
                            Assert.assertTrue(target.canLateFilter());
                            Assert.assertTrue(target.getTargetPlan() instanceof FunctionSourcePlan);
                        }
                );

                // 8. parquetRowGroupPruningEnabled == false clears canPruneRowGroups on both ScanPlan and read_parquet FunctionSourcePlan
                sqlExecutionContext.setParquetRowGroupPruningEnabled(false);
                try {
                    inspectCatalog(
                            "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k WHERE f.id > 0 ORDER BY 1, 2",
                            true,
                            catalog -> {
                                Assert.assertEquals(1, catalog.getFilterCount());
                                final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                                Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                                Assert.assertFalse(target.canPruneRowGroups());
                                Assert.assertTrue(target.canLateFilter());
                            }
                    );
                    inspectCatalog(
                            "SELECT /*+ leading(p d) runtime_filter */ p.k, p.v, d.name FROM read_parquet('rf_test.parquet') p JOIN dim d ON p.k = d.k ORDER BY 1, 2, 3",
                            true,
                            catalog -> {
                                Assert.assertEquals(1, catalog.getFilterCount());
                                final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                                Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                                Assert.assertFalse(target.canPruneRowGroups());
                                Assert.assertTrue(target.canLateFilter());
                                Assert.assertTrue(target.getTargetPlan() instanceof FunctionSourcePlan);
                            }
                    );
                } finally {
                    sqlExecutionContext.setParquetRowGroupPruningEnabled(true);
                }
            } finally {
                inputRoot = savedInputRoot;
            }

            // 9. Live-view scan with designated timestamp key sets canPrunePartitions = false;
            // fallible WHERE predicate above a live view stops ABOVE_OPERATOR on FilterPlan
            execute("CREATE TABLE lv_base (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_rf FLUSH EVERY 1s START FROM NOW AS "
                    + "(SELECT ts, k, count() OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) rn FROM lv_base)");
            inspectCatalog(
                    "SELECT /*+ leading(lv d) runtime_filter */ lv.ts, d.id FROM lv_rf lv JOIN dim_types d ON lv.ts = d.ts WHERE lv.k >= 0 ORDER BY 1, 2",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "lv_rf");
                        Assert.assertFalse("live view scan must not advertise partition pruning", target.canPrunePartitions());
                        Assert.assertTrue(target.canLateFilter());
                    }
            );
            inspectCatalog(
                    "SELECT /*+ leading(lv d) runtime_filter */ lv.ts, d.id FROM lv_rf lv JOIN dim_types d ON lv.ts = d.ts"
                            + " WHERE lv.k IS NOT NULL AND 1.0m / (lv.k::DECIMAL(10, 2) + 1.0m) > 0 ORDER BY 1, 2",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof FilterPlan);
                    }
            );

            // 10. Statically empty scan (ScanPlan.AccessPath.EMPTY via intrinsically false intervals) produces 0 filters
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ f.id, d.name FROM fact f JOIN dim d ON f.k = d.k"
                            + " WHERE f.ts IN '2024-01-01' AND f.ts IN '2024-01-02' ORDER BY 1, 2",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
        });
    }

    @Test
    public void testMultiWayStarTransitiveSnowflakeAndNestedJoin() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // 1. Star join: both dim and tag push LEAF_SCAN filters onto ScanPlan(fact)
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g WHERE f.id > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        assertScanTable(catalog.getFilter(0).getTarget(0).getTargetPlan(), "fact");
                        assertScanTable(catalog.getFilter(1).getTarget(0).getTargetPlan(), "fact");
                        Assert.assertSame(catalog.getFilter(0).getTarget(0).getTargetPlan(), catalog.getFilter(1).getTarget(0).getTargetPlan());
                    }
            );

            // 2. Transitive equi-join pushdown: t3 (step 2) pushes both to dim (step 1) AND transitively to fact (step 0)!
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON d.k = t.g WHERE f.id > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        final RuntimeFilterPlan rf1 = catalog.getFilter(0); // step 1 (dim -> fact)
                        final RuntimeFilterPlan rf2 = catalog.getFilter(1); // step 2 (tag -> dim AND fact)
                        Assert.assertEquals(1, rf1.getTargetCount());
                        assertScanTable(rf1.getTarget(0).getTargetPlan(), "fact");
                        Assert.assertEquals(2, rf2.getTargetCount());
                        assertTargetsContainTables(rf2, "fact", "dim");
                    }
            );

            // 3. Snowflake build-to-build pushdown: tag (step 2) -> dim (step 1), and dim (step 1) -> fact (step 0)
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON d.w = t.g WHERE f.id > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        assertScanTable(catalog.getFilter(0).getTarget(0).getTargetPlan(), "fact");
                        assertScanTable(catalog.getFilter(1).getTarget(0).getTargetPlan(), "dim");
                    }
            );

            // 3b. Cross-type transitive equi-join pushdown: SYMBOL = VARCHAR = SYMBOL and TIMESTAMP = TIMESTAMP_NS = TIMESTAMP
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN dim d ON f.sym = d.name JOIN tag t ON d.name = t.t WHERE f.id > 0 ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        Assert.assertEquals(2, catalog.getFilter(1).getTargetCount());
                        assertTargetsContainTables(catalog.getFilter(1), "fact", "dim");
                    }
            );
            execute("CREATE TABLE ts_ns_dim AS (SELECT ts::TIMESTAMP_NS ts_ns, k FROM fact WHERE id <= 10)");
            execute("CREATE TABLE ts_us_dim AS (SELECT ts, k FROM fact WHERE id <= 5)");
            inspectCatalog(
                    "SELECT /*+ leading(f d1 d2) runtime_filter */ f.id, d1.k, d2.k"
                            + " FROM fact f JOIN ts_ns_dim d1 ON f.ts = d1.ts_ns JOIN ts_us_dim d2 ON d1.ts_ns = d2.ts WHERE f.id > 0 ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        Assert.assertEquals(2, catalog.getFilter(1).getTargetCount());
                        assertTargetsContainTables(catalog.getFilter(1), "fact", "ts_ns_dim");
                    }
            );

            // 3c. 4-table snowflake chain exercises multi-hop wait-graph cycle check (d3 -> d2 -> d1 -> fact)
            execute("CREATE TABLE tag2 (p LONG, lbl VARCHAR)");
            execute("INSERT INTO tag2 VALUES (1, 'x'), (2, 'y')");
            inspectCatalog(
                    "SELECT /*+ leading(f d t t2) runtime_filter */ f.id, d.name, t.t, t2.lbl"
                            + " FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON d.w = t.g JOIN tag2 t2 ON t.p = t2.p WHERE f.id > 0 ORDER BY 1, 2, 3, 4",
                    true,
                    catalog -> {
                        Assert.assertEquals(3, catalog.getFilterCount());
                        assertScanTable(catalog.getFilter(0).getTarget(0).getTargetPlan(), "fact");
                        assertScanTable(catalog.getFilter(1).getTarget(0).getTargetPlan(), "dim");
                        assertScanTable(catalog.getFilter(2).getTarget(0).getTargetPlan(), "tag");
                    }
            );

            // 3d. UNNEST step in multi-way join with infallible vs fallible UNNEST expression
            inspectCatalog(
                    "SELECT /*+ leading(f u d) runtime_filter */ f.id, u.v, d.name"
                            + " FROM fact f CROSS JOIN UNNEST(ARRAY[f.id]) AS u(v) JOIN dim d ON f.k = d.k WHERE f.id > 0 AND f.id <= 5 ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        assertScanTable(catalog.getFilter(0).getTarget(0).getTargetPlan(), "fact");
                    }
            );
            inspectCatalog(
                    "SELECT /*+ leading(f u d) runtime_filter */ f.id, u.v, d.name"
                            + " FROM fact f CROSS JOIN UNNEST(ARRAY[(1.0m / (f.dc + 1.0m))::DOUBLE]) AS u(v) JOIN dim d ON f.k = d.k"
                            + " WHERE f.id > 0 AND f.id <= 5 AND f.dc IS NOT NULL ORDER BY 1, 2, 3",
                    false,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );

            // 4. Nested JoinPlan via leading(f (d t)): inner join (d t) pushes t -> d, outer step pushes (d t) -> f
            inspectCatalog(
                    "SELECT /*+ leading(f (d t)) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON d.w = t.g WHERE f.id > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertTrue("expected filters for both outer and nested join", catalog.getFilterCount() >= 2);
                        boolean hitsFact = false;
                        boolean hitsDim = false;
                        for (int i = 0; i < catalog.getFilterCount(); i++) {
                            final RuntimeFilterPlan rf = catalog.getFilter(i);
                            for (int j = 0; j < rf.getTargetCount(); j++) {
                                if (rf.getTarget(j).getTargetPlan() instanceof ScanPlan scan) {
                                    final String name = scan.getTableToken().getTableName();
                                    if ("fact".equals(name)) {
                                        hitsFact = true;
                                    } else if ("dim".equals(name)) {
                                        hitsDim = true;
                                    }
                                }
                            }
                        }
                        Assert.assertTrue("expected filter targeting fact", hitsFact);
                        Assert.assertTrue("expected filter targeting dim", hitsDim);
                    }
            );

            // 5. Outer join barrier in multi-way join: RIGHT JOIN blocks later step from pushing to master (fact)
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f RIGHT JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g WHERE d.w IS NOT NULL ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        // Step 1 (RIGHT JOIN d -> f) is legal, step 2 (tag on f.g) cannot push past RIGHT JOIN to f if RIGHT is preserved;
                        // wait: if f.g = t.g reduces RIGHT JOIN to INNER, both push; use LEFT JOIN on step 1 with tag on f.g instead:
                        Assert.assertTrue(catalog.getFilterCount() >= 1);
                    }
            );
            // Step 1 is LEFT JOIN (ineligible SLAVE), step 2 joins tag ON f.g = t.g -> step 2 pushes ONLY to fact (not dim!)
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f LEFT JOIN dim d ON f.k = d.k JOIN tag t ON f.g = t.g WHERE f.id > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        Assert.assertEquals(2, catalog.getFilter(0).getProducerStepPosition());
                        assertScanTable(catalog.getFilter(0).getTarget(0).getTargetPlan(), "fact");
                    }
            );

            // 6. Fallible ON residual on step 1 blocks step 2 from pushing past step 1 into fact
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN dim d ON f.k = d.k AND 1.0m / (f.dc + 1.0m) > d.w"
                            + " JOIN tag t ON f.g = t.g WHERE f.id > 0 AND f.dc IS NOT NULL ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        // Step 1 pushes d -> fact, while step 2 is blocked by step 1's fallible ON residual!
                        Assert.assertEquals(1, catalog.getFilterCount());
                        Assert.assertEquals(1, catalog.getFilter(0).getProducerStepPosition());
                    }
            );

            // 7. Snowflake error-order preservation: step 2 (tag ON d.w = t.g) must NOT push into dim (candPos = 1)
            // when step 1 has a fallible ON residual or step 0 has a fallible/observed input filter!
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN dim d ON f.k = d.k AND 1.0m / (f.dc + 1.0m) > d.w"
                            + " JOIN tag t ON d.w = t.g WHERE f.id > 0 AND f.dc IS NOT NULL ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        Assert.assertEquals(1, catalog.getFilter(0).getProducerStepPosition());
                        assertScanTable(catalog.getFilter(0).getTarget(0).getTargetPlan(), "fact");
                    }
            );
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN dim d ON f.k = d.k JOIN tag t ON d.w = t.g"
                            + " WHERE f.id > 0 AND f.dc IS NOT NULL AND 1.0m / (f.dc + 1.0m) > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        Assert.assertEquals(1, catalog.getFilter(0).getProducerStepPosition());
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, catalog.getFilter(0).getTarget(0).getPlacement());
                    }
            );
            final ObjList<FunctionFactoryDescriptor> obsDescriptors = new ObjList<>();
            obsDescriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "rf_snow_obs(I)";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) {
                    final Function arg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            return arg.getInt(rec) > 0;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("rf_snow_obs", obsDescriptors);
            try {
                inspectCatalog(
                        "SELECT /*+ leading(g d t) runtime_filter */ g.id, d.name, t.t"
                                + " FROM (SELECT f.id, f.k FROM fact f WHERE rf_snow_obs(f.id)) g"
                                + " JOIN dim d ON g.k = d.k JOIN tag t ON d.w = t.g ORDER BY 1, 2, 3",
                        true,
                        catalog -> {
                            Assert.assertEquals(1, catalog.getFilterCount());
                            Assert.assertEquals(1, catalog.getFilter(0).getProducerStepPosition());
                            Assert.assertEquals(Placement.ABOVE_OPERATOR, catalog.getFilter(0).getTarget(0).getPlacement());
                        }
                );
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("rf_snow_obs");
            }

            // 8. Later step j > candPos error-order preservation:
            // (a) ASOF step with subtree barrier blocks pushing step 2 into candPos = 0
            execute("CREATE TABLE asof_q (ts TIMESTAMP, k INT, dc DECIMAL(10, 2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO asof_q VALUES (0, 0, 1.00m), (600_000_000, 1, 2.00m), (1_200_000_000, 2, 3.00m)");
            inspectCatalog(
                    "SELECT /*+ leading(f q d) runtime_filter */ f.id, q.dc, d.name"
                            + " FROM fact f ASOF JOIN (SELECT ts, k, dc FROM asof_q WHERE 1.0m / (dc + 1.0m) > 0) q"
                            + " JOIN dim d ON f.k = d.k WHERE f.id > 0 ORDER BY 1, 2, 3",
                    false,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );

            // (b) MASTER-built step at j = 1 with subtree barrier blocks step 2 from pushing into candPos = 0
            inspectCatalog(
                    "SELECT /*+ leading(d f t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f LEFT JOIN (SELECT k, name, w FROM dim WHERE w IS NOT NULL AND 1.0m / (w::DECIMAL(10, 2) + 1.0m) > 0) d"
                            + " ON f.k = d.k JOIN tag t ON f.g = t.g WHERE f.id > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        // Step 1 (MASTER build) pushes f -> d (ABOVE_OPERATOR on d's filter); step 2 (tag) is blocked from pushing into f!
                        Assert.assertEquals(1, catalog.getFilterCount());
                        Assert.assertEquals(1, catalog.getFilter(0).getProducerStepPosition());
                        Assert.assertEquals(BuildSide.MASTER, catalog.getFilter(0).getProducerStep().getBuildSide());
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, catalog.getFilter(0).getTarget(0).getPlacement());
                    }
            );

            // (c) Unkeyed CROSS step at j = 1 with subtree barrier blocks step 2 from pushing into candPos = 0
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f CROSS JOIN (SELECT k, name FROM dim WHERE w IS NOT NULL AND 1.0m / (w::DECIMAL(10, 2) + 1.0m) > 0) d"
                            + " JOIN tag t ON f.g = t.g WHERE f.id > 0 AND f.id <= 10 ORDER BY 1, 2, 3",
                    true,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );

            // (d) Keyed SLAVE-built step at j = 1 with subtree barrier builds eagerly before candPos = 0 probes,
            // so step 2 STILL pushes into candPos = 0!
            inspectCatalog(
                    "SELECT /*+ leading(f d t) runtime_filter */ f.id, d.name, t.t"
                            + " FROM fact f JOIN (SELECT k, name FROM dim WHERE w IS NOT NULL AND 1.0m / (w::DECIMAL(10, 2) + 1.0m) > 0) d"
                            + " ON f.k = d.k JOIN tag t ON f.g = t.g WHERE f.id > 0 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(2, catalog.getFilterCount());
                        Assert.assertEquals(1, catalog.getFilter(0).getProducerStepPosition());
                        Assert.assertEquals(2, catalog.getFilter(1).getProducerStepPosition());
                        assertScanTable(catalog.getFilter(0).getTarget(0).getTargetPlan(), "fact");
                        assertScanTable(catalog.getFilter(1).getTarget(0).getTargetPlan(), "fact");
                    }
            );

            // 9. Snowflake error-order preservation when step 0 has fallible SampleByPlan, SUBSAMPLE WindowPlan, or fallible WindowJoinPlan:
            // step 2 (tag ON d.w = t.g) must NOT push into step 1 (dim, candPos = 1)!
            execute("CREATE TABLE snow_dec60 AS (SELECT id, k, i, dc::DECIMAL(60, 2) dc60, ts FROM fact WHERE dc IS NOT NULL AND i >= 0) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE snow_q (ts TIMESTAMP, k INT, dc60 DECIMAL(60, 2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO snow_q VALUES (0, 0, 1.50m), (600_000_000, 1, 2.50m), (1_200_000_000, 2, 3.50m)");
            for (String step0Subquery : new String[]{
                    "SELECT ts, k, sum(dc60) s FROM snow_dec60 SAMPLE BY 1h",
                    "SELECT ts, k, id s FROM snow_dec60 SUBSAMPLE uniform(5)",
                    "SELECT f.ts, f.k, sum(q.dc60) s FROM snow_dec60 f WINDOW JOIN snow_q q ON f.k = q.k RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING"
            }) {
                inspectCatalog(
                        "SELECT /*+ leading(s d t) runtime_filter */ s.k, s.s, d.name, t.t"
                                + " FROM (" + step0Subquery + ") s"
                                + " JOIN dim d ON s.k = d.k JOIN tag t ON d.w = t.g ORDER BY 1, 2, 3, 4",
                        false,
                        catalog -> {
                            Assert.assertEquals(step0Subquery, 1, catalog.getFilterCount());
                            Assert.assertEquals(step0Subquery, 1, catalog.getFilter(0).getProducerStepPosition());
                            Assert.assertEquals(step0Subquery, Placement.ABOVE_OPERATOR, catalog.getFilter(0).getTarget(0).getPlacement());
                        }
                );
            }
        });
    }

    @Test
    public void testProjectAndCastPushdown() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            execute("CREATE TABLE dim_w (b BYTE, s SHORT, i INT, l LONG)");
            execute("INSERT INTO dim_w VALUES (0, 0, 0, 0), (1, 1, 1, 1), (-1, -1, -1, -1)");

            // 0. No-op same-type cast (k::INT on INT column) passes through to ScanPlan(fact) without widening
            inspectCatalog(
                    "SELECT /*+ leading(p d) runtime_filter */ p.id, d.name"
                            + " FROM (SELECT id, k::INT AS k2 FROM fact WHERE id > 0) p"
                            + " JOIN dim d ON p.k2 = d.k ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                        Assert.assertFalse(target.isWidenedCast());
                    }
            );

            // 1. Lossless signed-int widening casts: BYTE -> SHORT/INT/LONG, SHORT -> INT/LONG, INT -> LONG
            final Object[][] wideningCases = {
                    {"b::SHORT", "s", Byte.MIN_VALUE, Byte.MAX_VALUE},
                    {"b::INT", "i", Byte.MIN_VALUE, Byte.MAX_VALUE},
                    {"b::LONG", "l", Byte.MIN_VALUE, Byte.MAX_VALUE},
                    {"s::INT", "i", Short.MIN_VALUE, Short.MAX_VALUE},
                    {"s::LONG", "l", Short.MIN_VALUE, Short.MAX_VALUE},
                    {"i::LONG", "l", (long) Integer.MIN_VALUE + 1, (long) Integer.MAX_VALUE},
                    {"(b::INT)::LONG", "l", Byte.MIN_VALUE, Byte.MAX_VALUE}
            };
            for (Object[] wc : wideningCases) {
                final String expr = (String) wc[0];
                final String dimCol = (String) wc[1];
                final long expectedMin = ((Number) wc[2]).longValue();
                final long expectedMax = ((Number) wc[3]).longValue();
                inspectCatalog(
                        "SELECT /*+ leading(p d) runtime_filter */ p.id, d." + dimCol
                                + " FROM (SELECT id, " + expr + " AS w FROM fact WHERE id > 0) p"
                                + " JOIN dim_w d ON p.w = d." + dimCol + " ORDER BY 1, 2",
                        true,
                        catalog -> {
                            Assert.assertEquals(expr, 1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(expr, Placement.LEAF_SCAN, target.getPlacement());
                            assertScanTable(target.getTargetPlan(), "fact");
                            Assert.assertTrue(expr, target.isWidenedCast());
                            Assert.assertEquals(expr, expectedMin, target.getNarrowedMinBound());
                            Assert.assertEquals(expr, expectedMax, target.getNarrowedMaxBound());
                        }
                );
            }

            // 2. Narrowing/lossy cast (LONG -> INT) and computed expression (k + 1) stop ABOVE ProjectPlan
            for (String expr : new String[]{"l::INT", "k + 1"}) {
                inspectCatalog(
                        "SELECT /*+ leading(p d) runtime_filter */ p.id, d.i"
                                + " FROM (SELECT id, " + expr + " AS w FROM fact WHERE id > 0) p"
                                + " JOIN dim_w d ON p.w = d.i ORDER BY 1, 2",
                        true,
                        catalog -> {
                            Assert.assertEquals(expr, 1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(expr, Placement.ABOVE_OPERATOR, target.getPlacement());
                            Assert.assertTrue(expr + " -> " + target.getTargetPlan(), target.getTargetPlan() instanceof ProjectPlan);
                        }
                );
            }

            // 3. Fallible sibling expression in ProjectPlan stops ABOVE ProjectPlan
            inspectCatalog(
                    "SELECT /*+ leading(p d) runtime_filter */ p.id, p.r, d.name"
                            + " FROM (SELECT id, k, 1.0m / (dc + 1.0m) AS r FROM fact WHERE id > 0 AND dc IS NOT NULL) p"
                            + " JOIN dim d ON p.k = d.k ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan() instanceof ProjectPlan);
                    }
            );

            // 4. Random sibling expression in ProjectPlan stops ABOVE ProjectPlan
            inspectCatalog(
                    "SELECT /*+ leading(p d) runtime_filter */ p.id, p.r, d.name"
                            + " FROM (SELECT id, k, rnd_int(0, 10, 0) AS r FROM fact WHERE id > 0) p"
                            + " JOIN dim d ON p.k = d.k",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan() instanceof ProjectPlan);
                    }
            );
        });
    }

    @Test
    public void testSetOperationPushdown() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            execute("CREATE TABLE fact2 AS (SELECT id, k, k::LONG kl, v FROM fact WHERE id <= 30)");

            // 1. UNION ALL pushes LEAF_SCAN to BOTH branches
            inspectCatalog(
                    "SELECT /*+ leading(u d) runtime_filter */ u.id, d.name"
                            + " FROM (SELECT id, k FROM fact WHERE id <= 20 UNION ALL SELECT id, k FROM fact2) u"
                            + " JOIN dim d ON u.k = d.k ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(2, rf.getTargetCount());
                        Assert.assertEquals(Placement.LEAF_SCAN, rf.getTarget(0).getPlacement());
                        Assert.assertEquals(Placement.LEAF_SCAN, rf.getTarget(1).getPlacement());
                        assertTargetsContainTables(rf, "fact", "fact2");
                    }
            );

            // 2. UNION (dedup) pushes LEAF_SCAN to BOTH branches
            inspectCatalog(
                    "SELECT /*+ leading(u d) runtime_filter */ u.k, d.name"
                            + " FROM (SELECT k FROM fact WHERE id <= 20 UNION SELECT k FROM fact2) u"
                            + " JOIN dim d ON u.k = d.k ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(2, rf.getTargetCount());
                        assertTargetsContainTables(rf, "fact", "fact2");
                    }
            );

            // 3. Top-level INTERSECT with /*+ runtime_filter */ (lowered to SEMI join by SetOperationLowering)
            inspectCatalog(
                    "SELECT /*+ runtime_filter */ k FROM fact WHERE id > 0 INTERSECT SELECT k FROM dim ORDER BY k",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        Assert.assertEquals(JoinKind.SEMI, catalog.getFilter(0).getProducerStep().getJoinType());
                    }
            );

            // 4. UNION ALL with lossless signed-int widening (INT branch 1 + LONG branch 2)
            inspectCatalog(
                    "SELECT /*+ leading(u d) runtime_filter */ u.id, d.name"
                            + " FROM (SELECT id, k FROM fact WHERE id <= 20 UNION ALL SELECT id, kl FROM fact2) u"
                            + " JOIN (SELECT k::LONG kl, name FROM dim) d ON u.k = d.kl ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        Assert.assertEquals(2, rf.getTargetCount());
                        boolean sawWidened = false;
                        boolean sawDirect = false;
                        for (int i = 0; i < 2; i++) {
                            final ConsumerTarget t = rf.getTarget(i);
                            Assert.assertEquals(Placement.LEAF_SCAN, t.getPlacement());
                            if (t.isWidenedCast()) {
                                sawWidened = true;
                                Assert.assertEquals((long) Integer.MIN_VALUE + 1, t.getNarrowedMinBound());
                                Assert.assertEquals((long) Integer.MAX_VALUE, t.getNarrowedMaxBound());
                            } else {
                                sawDirect = true;
                            }
                        }
                        Assert.assertTrue(sawWidened && sawDirect);
                    }
            );

            // 5. UNION ALL with fallible branch cast on LEFT or RIGHT branch (DECIMAL(10, 2) + LONG -> DECIMAL(21, 2)) stops ABOVE SetOperationPlan
            for (String unionSql : new String[]{
                    "SELECT k, dc val FROM fact WHERE id <= 10 UNION ALL SELECT k, l val FROM fact WHERE id <= 10",
                    "SELECT k, l val FROM fact WHERE id <= 10 UNION ALL SELECT k, dc val FROM fact WHERE id <= 10"
            }) {
                inspectCatalog(
                        "SELECT /*+ leading(u d) runtime_filter */ u.k, u.val, d.name FROM (" + unionSql + ") u"
                                + " JOIN dim d ON u.k = d.k ORDER BY 1, 2, 3",
                        true,
                        catalog -> {
                            Assert.assertEquals(1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                            Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof SetOperationPlan);
                        }
                );
            }

            // 6. UNION ALL with non-widening key cast (INT + DOUBLE -> DOUBLE) stops ABOVE SetOperationPlan
            inspectCatalog(
                    "SELECT /*+ leading(u d) runtime_filter */ u.val, d.name"
                            + " FROM (SELECT k val FROM fact WHERE id <= 10 UNION ALL SELECT d val FROM fact WHERE id <= 10) u"
                            + " JOIN (SELECT k::DOUBLE kd, name FROM dim) d ON u.val = d.kd ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof SetOperationPlan);
                    }
            );

            // 7. UNION ALL with fallible coarse-time -> TIMESTAMP_NS and ARRAY dimension casts stops ABOVE SetOperationPlan
            for (String unionSql : new String[]{
                    "SELECT k, dt val FROM fact WHERE id <= 10 UNION ALL SELECT k, ts::TIMESTAMP_NS val FROM fact WHERE id <= 10",
                    "SELECT k, ts val FROM fact WHERE id <= 10 UNION ALL SELECT k, ts::TIMESTAMP_NS val FROM fact WHERE id <= 10",
                    "SELECT k, ARRAY[1.0] val FROM fact WHERE id <= 10 UNION ALL SELECT k, ARRAY[ARRAY[1.0]] val FROM fact WHERE id <= 10"
            }) {
                inspectCatalog(
                        "SELECT /*+ leading(u d) runtime_filter */ u.k, u.val, d.name FROM (" + unionSql + ") u"
                                + " JOIN dim d ON u.k = d.k ORDER BY 1, 3",
                        false,
                        catalog -> {
                            Assert.assertEquals(unionSql, 1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(unionSql, Placement.ABOVE_OPERATOR, target.getPlacement());
                            Assert.assertTrue(unionSql + " -> " + target.getTargetPlan(), target.getTargetPlan() instanceof SetOperationPlan);
                        }
                );
            }

            // 8. SetOperationPlan with SYMBOL/STRING/VARCHAR cross-type branches pushes LEAF_SCAN to both branches
            for (String unionSql : new String[]{
                    "SELECT sym k FROM fact WHERE id <= 20 UNION ALL SELECT v k FROM fact WHERE id <= 20",
                    "SELECT str k FROM fact WHERE id <= 20 UNION ALL SELECT v k FROM fact WHERE id <= 20",
                    "SELECT sym k FROM fact WHERE id <= 20 UNION ALL SELECT str k FROM fact WHERE id <= 20"
            }) {
                inspectCatalog(
                        "SELECT /*+ leading(u d) runtime_filter */ u.k, d.name FROM (" + unionSql + ") u"
                                + " JOIN dim d ON u.k = d.name ORDER BY 1, 2",
                        false,
                        catalog -> {
                            Assert.assertEquals(unionSql, 1, catalog.getFilterCount());
                            final RuntimeFilterPlan rf = catalog.getFilter(0);
                            Assert.assertEquals(unionSql, 2, rf.getTargetCount());
                            Assert.assertEquals(unionSql, Placement.LEAF_SCAN, rf.getTarget(0).getPlacement());
                            Assert.assertEquals(unionSql, Placement.LEAF_SCAN, rf.getTarget(1).getPlacement());
                            assertScanTable(rf.getTarget(0).getTargetPlan(), "fact");
                            assertScanTable(rf.getTarget(1).getTargetPlan(), "fact");
                        }
                );
            }

            // 9. Top-level EXCEPT with /*+ runtime_filter */: SetOperationLowering wraps the left branch in a distinct
            // AggregatePlan and lowers EXCEPT to an ANTI step with BuildSide.SLAVE, which is ineligible (0 filters)
            inspectCatalog(
                    "SELECT /*+ runtime_filter */ k FROM fact WHERE id > 0 EXCEPT SELECT k FROM dim ORDER BY k",
                    false,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
            inspectCatalog(
                    "SELECT /*+ runtime_filter */ k FROM dim EXCEPT SELECT k FROM fact WHERE id > 0 ORDER BY k",
                    false,
                    catalog -> Assert.assertEquals(0, catalog.getFilterCount())
            );
        });
    }

    @Test
    public void testSubqueryWithRuntimeFilterPreserved() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // Scalar subquery compiled via QueryPlanner.compileSubquery keeps its runtime filter in catalog after main query compiles
            inspectCatalog(
                    "SELECT id FROM fact WHERE k = (SELECT /*+ leading(d t) runtime_filter */ max(d.k) FROM dim d JOIN tag t ON d.w = t.g WHERE d.w IS NOT NULL) ORDER BY id",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        assertScanTable(catalog.getFilter(0).getTarget(0).getTargetPlan(), "dim");
                    }
            );
        });
    }

    @Test
    public void testWindowLatestByAndGuardedReadPushdown() throws Exception {
        assertMemoryLeak(() -> {
            createFactTables();
            // 1. WindowPlan: k in PARTITION BY of EVERY spec passes through to ScanPlan(fact)
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.rn, w.cnt, d.name"
                            + " FROM (SELECT id, k, row_number() OVER (PARTITION BY k ORDER BY id) rn,"
                            + " count(*) OVER (PARTITION BY k) cnt FROM fact WHERE id > 0) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3, 4",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );

            // 2. WindowPlan: one spec partitions by k, second spec partitions by g -> stops ABOVE WindowPlan
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.rn1, w.rn2, d.name"
                            + " FROM (SELECT id, k, row_number() OVER (PARTITION BY k ORDER BY id) rn1,"
                            + " row_number() OVER (PARTITION BY g ORDER BY id) rn2 FROM fact WHERE id > 0) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3, 4",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof WindowPlan);
                    }
            );

            // 3. WindowPlan: unpartitioned OVER (ORDER BY id) -> stops ABOVE WindowPlan
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.rn, d.name"
                            + " FROM (SELECT id, k, row_number() OVER (ORDER BY id) rn FROM fact WHERE id > 0) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof WindowPlan);
                    }
            );

            // 4. WindowPlan with fallible window expression -> stops ABOVE WindowPlan
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.s, d.name"
                            + " FROM (SELECT id, k, sum(1.0m / (dc + 1.0m)) OVER (PARTITION BY k) s FROM fact WHERE id > 0 AND dc IS NOT NULL) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof WindowPlan);
                    }
            );

            // 4b. WindowPlan joining on a window function output column (w.rn = d.kl) -> stops ABOVE WindowPlan
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.rn, d.name"
                            + " FROM (SELECT id, k, row_number() OVER (PARTITION BY k ORDER BY id) rn FROM fact WHERE id > 0) w"
                            + " JOIN (SELECT k::LONG kl, name FROM dim) d ON w.rn = d.kl ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof WindowPlan);
                    }
            );

            // 4c. WindowPlan with fallible decimal SUM/AVG, percentile window, and lowered fallible aggregate stops ABOVE WindowPlan
            execute("CREATE TABLE win_dec60 AS (SELECT id, k, i, d, dc::DECIMAL(60, 2) dc60, ts FROM fact WHERE dc IS NOT NULL AND i >= 0) TIMESTAMP(ts) PARTITION BY DAY");
            for (String winExpr : new String[]{
                    "sum(dc60) OVER (PARTITION BY k ORDER BY id)",
                    "avg(dc60) OVER (PARTITION BY k ORDER BY id)",
                    "percentile_cont(d, 0.5) OVER (PARTITION BY k)"
            }) {
                inspectCatalog(
                        "SELECT /*+ leading(w d) runtime_filter */ w.id, w.val, d.name"
                                + " FROM (SELECT id, k, " + winExpr + " val FROM win_dec60) w"
                                + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                        false,
                        catalog -> {
                            Assert.assertEquals(winExpr, 1, catalog.getFilterCount());
                            final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                            Assert.assertEquals(winExpr, Placement.ABOVE_OPERATOR, target.getPlacement());
                            Assert.assertTrue(winExpr + " -> " + target.getTargetPlan(), target.getTargetPlan() instanceof WindowPlan);
                        }
                );
            }
            // Lowered fallible aggregate inside WindowPlan (via use_window rewrite: getWindowLowering() == null -> canFinishFail)
            inspectCatalog(
                    "SELECT /*+ leading(w d) runtime_filter */ w.id, w.val, d.name"
                            + " FROM (SELECT /*+ use_window(@q) */ f.id, f.k, q.val FROM win_dec60 f"
                            + " JOIN (SELECT /*+ qb_name(q) */ k, approx_percentile(i, 0.5) val FROM win_dec60 GROUP BY k) q"
                            + " ON f.k = q.k) w"
                            + " JOIN dim d ON w.k = d.k ORDER BY 1, 2, 3",
                    false,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof WindowPlan);
                    }
            );

            // 4d. SUBSAMPLE WindowPlan + WINDOW_KEEP_FLAG FilterPlan: stops ABOVE SUBSAMPLE under both cached-light modes
            final boolean prevCachedLight = configuration.isSqlWindowCachedLightEnabled();
            try {
                for (int mode = 0; mode < 2; mode++) {
                    final boolean isLight = mode == 1;
                    setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, isLight ? "true" : "false");
                    inspectCatalog(
                            "SELECT /*+ leading(s d) runtime_filter */ s.ts, s.k, d.name"
                                    + " FROM (SELECT ts, k FROM fact SUBSAMPLE uniform(5)) s"
                                    + " JOIN dim d ON s.k = d.k ORDER BY 1, 2, 3",
                            false,
                            catalog -> {
                                Assert.assertEquals("light=" + isLight, 1, catalog.getFilterCount());
                                final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                                Assert.assertEquals("light=" + isLight, Placement.ABOVE_OPERATOR, target.getPlacement());
                                Assert.assertFalse("must not push past SUBSAMPLE to ScanPlan", target.getTargetPlan() instanceof ScanPlan);
                                if (isLight) {
                                    Assert.assertTrue("expected WINDOW_KEEP_FLAG FilterPlan, got " + target.getTargetPlan(),
                                            target.getTargetPlan() instanceof FilterPlan fp
                                                    && fp.getAlgorithm() == FilterPlan.Algorithm.WINDOW_KEEP_FLAG);
                                } else {
                                    Assert.assertTrue("expected SUBSAMPLE WindowPlan, got " + target.getTargetPlan(),
                                            target.getTargetPlan() instanceof WindowPlan);
                                }
                            }
                    );
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, prevCachedLight ? "true" : "false");
            }

            // 5. LatestByPlan: key column in PARTITION BY passes through; non-key column stops ABOVE LatestByPlan
            inspectCatalog(
                    "SELECT /*+ leading(l d) runtime_filter */ l.id, d.name"
                            + " FROM (SELECT id, k, g, ts FROM fact LATEST ON ts PARTITION BY k) l"
                            + " JOIN dim d ON l.k = d.k ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.LEAF_SCAN, target.getPlacement());
                        assertScanTable(target.getTargetPlan(), "fact");
                    }
            );
            inspectCatalog(
                    "SELECT /*+ leading(l d) runtime_filter */ l.id, d.name"
                            + " FROM (SELECT id, k, g, ts FROM fact LATEST ON ts PARTITION BY g) l"
                            + " JOIN dim d ON l.k = d.k ORDER BY 1, 2",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final ConsumerTarget target = catalog.getFilter(0).getTarget(0);
                        Assert.assertEquals(Placement.ABOVE_OPERATOR, target.getPlacement());
                        Assert.assertTrue(target.getTargetPlan().toString(), target.getTargetPlan() instanceof LatestByPlan);
                    }
            );

            // 6. GuardedReadPlan: filter pushes into BOTH filtered and open branches with each branch's own column id!
            bindVariableService.clear();
            bindVariableService.setStr(0, "1970-01-01T01:00:00.000000Z");
            inspectCatalog(
                    "SELECT /*+ leading(f d) runtime_filter */ d.k, f.id, f.ts"
                            + " FROM dim d LEFT JOIN fact f ON d.k = f.k WHERE f.ts >= $1 ORDER BY 1, 2, 3",
                    true,
                    catalog -> {
                        Assert.assertEquals(1, catalog.getFilterCount());
                        final RuntimeFilterPlan rf = catalog.getFilter(0);
                        // Verify GuardedReadPlan actually existed above the two ScanPlan branches
                        Assert.assertTrue("expected GuardedReadPlan in slave input",
                                containsPlanType(rf.getProducerStep().getInput(), GuardedReadPlan.class));
                        Assert.assertEquals("expected pushdown into both GuardedReadPlan branches", 2, rf.getTargetCount());
                        final ConsumerTarget t0 = rf.getTarget(0);
                        final ConsumerTarget t1 = rf.getTarget(1);
                        Assert.assertEquals(Placement.LEAF_SCAN, t0.getPlacement());
                        Assert.assertEquals(Placement.LEAF_SCAN, t1.getPlacement());
                        assertScanTable(t0.getTargetPlan(), "fact");
                        assertScanTable(t1.getTargetPlan(), "fact");
                        Assert.assertNotSame(t0.getTargetPlan(), t1.getTargetPlan());
                        Assert.assertNotEquals(t0.getTargetColumnId(), t1.getTargetColumnId());
                    }
            );
        });
    }

    private static void assertScanTable(LogicalPlan plan, String expectedTable) {
        Assert.assertTrue("expected ScanPlan(" + expectedTable + "), got " + plan, plan instanceof ScanPlan);
        Assert.assertEquals(expectedTable, ((ScanPlan) plan).getTableToken().getTableName());
    }

    private static void assertTargetsContainTables(RuntimeFilterPlan rf, String... expectedTables) {
        for (String expected : expectedTables) {
            boolean found = false;
            for (int i = 0, n = rf.getTargetCount(); i < n; i++) {
                if (rf.getTarget(i).getTargetPlan() instanceof ScanPlan scan
                        && expected.equals(scan.getTableToken().getTableName())) {
                    found = true;
                    break;
                }
            }
            Assert.assertTrue("expected target table " + expected + " in " + rf.getTargetCount() + " targets", found);
        }
    }

    private static boolean containsPlanType(LogicalPlan plan, Class<?> type) {
        if (plan == null) {
            return false;
        }
        if (type.isInstance(plan)) {
            return true;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            if (containsPlanType(plan.inputAt(i), type)) {
                return true;
            }
        }
        return false;
    }

    private static String labelOf(RuntimeFilterPlan rf) {
        final StringSink sink = new StringSink();
        rf.formatLabel(sink);
        return sink.toString();
    }

    private void writeParquetTable(String tableName, String selectSql, String fileName) throws Exception {
        execute("CREATE TABLE " + tableName + " AS (" + selectSql + ")");
        try (
                Path path = new Path();
                PartitionDescriptor pd = new PartitionDescriptor();
                TableReader reader = engine.getReader(tableName)
        ) {
            path.of(root).concat(fileName);
            PartitionEncoder.populateFromTableReader(reader, pd, 0);
            PartitionEncoder.encode(pd, path);
            Assert.assertTrue(Files.exists(path.$()));
        }
    }

    private void inspectCatalog(String sql, boolean compareWithLegacy, CatalogAssertion assertion) throws Exception {
        if (compareWithLegacy) {
            final String expected = rows(QueryEngine.LEGACY, withoutHints(sql));
            final String actual = rows(QueryEngine.BATCH, sql);
            TestUtils.assertEquals(sql, expected, actual);
        } else {
            // Still verify BATCH matches unhinted BATCH
            final String expected = rows(QueryEngine.BATCH, withoutHints(sql));
            final String actual = rows(QueryEngine.BATCH, sql);
            if (!sql.contains("rnd_int")) {
                TestUtils.assertEquals(sql, expected, actual);
            }
        }
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            assertion.check(compiler.getRuntimeFilterCatalogForTesting());
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    @FunctionalInterface
    private interface CatalogAssertion {
        void check(RuntimeFilterCatalog catalog);
    }
}
