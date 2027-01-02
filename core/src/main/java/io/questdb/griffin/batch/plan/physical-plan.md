# The batch physical plan

This note defines the physical plan of the batch engine: what a plan holds, what
it may compute and when, and how an execution is built from it. It records the
invariants every node keeps, and the migration of the code to them.

## Layers

```
LogicalPlan            engine-neutral; the optimiser annotates the choices both
                       engines share: access path, join order, build side
   |
   |  batch planners   every batch-specific choice: segments and drivers,
   |                   delivery, read path, evaluation strategy, aggregation
   v
PhysicalPlan           immutable tree of physical nodes; owns the plan-scoped
                       artifacts: generated classes, programs of expressions
   |
   |  instantiate      one build path for every execution, the first included
   v
BatchExecution         operators, sources and drivers of one execution
   |
   |  open / release   per cursor: evaluates, allocates native memory, waits
   v
rows
```

A physical node (`PhysicalNode` and its subclasses) is both the description of
one operator, source or scan and the factory that builds it. That is the shape
of DuckDB's `PhysicalOperator`, which holds its plan facts and creates its own
global and local states. Postgres separates the same two things as `Plan` and
`PlanState`, and Velox as `PlanNode` and `Operator`.

The engine has no separate physical plan type in `griffin/plan`. The logical
plan stays engine-neutral, and the legacy engine never reads a batch node.

## Package layout

The batch engine lives under `io.questdb.griffin.batch` in nine packages:

| Package | Role |
|---|---|
| `batch` | Core execution runtime and plan outputs: `BatchExecution`, `DriverSegment`, `BatchDriver`, `OrderedGather`, `ReadyGather`, `MorselScheduler`, `BatchView`, `BufferPool`, `ExecutionMemory`, `ExecutionScope`, `SelectOutput`, `UpdateOutput`, `PlanAnalysis`, `ExplainSampling`, shared traits and leases |
| `batch.plan` | Physical plan tree, planners, delivery, and fallibility: `PhysicalPlan`, `PhysicalNode`, `PhysicalOperator`, `PhysicalSource`, `PhysicalSegment`, `BatchPlanGenerator`, `BatchSegmentPlanner`, `BatchOperatorLowering`, `BatchAggregatePlanner`, `BatchJoinPlanner`, `DriverJoinPlanner`, `DeliveryPlanning`, `BatchFallibility`, `ExplainNode` |
| `batch.scan` | Table, Parquet, Delta, and index scans: `TableScan`, `IoTableScan`, `MorselSource`, `IoMorselSource`, `ScanRows`, `ScanAccess`, `RuntimeFilterPushdown`, `BatchIndexFetch`, `FrameStorages`, `DecodeWindows`, `ReadPathPolicy` |
| `batch.expr` | Expression lowering and row operators: `NativeExpression`, `NativeExpressionLowering`, `NativeProjection`, `NativePredicate`, `BatchFilter`, `BatchProjection`, `BatchLazyProjection`, `DynamicFilterOperator`, `ExpressionPlanData` |
| `batch.agg` | Aggregation, DISTINCT, SAMPLE BY, FILL, and LATEST ON: `HashGroups`, `HashGroupBy`, `StreamGroups`, `StreamGroupBy`, `BatchDistinct`, `BatchFill`, `KeyedFill`, `RoundsInput`, `GroupSpec`, `FillSpec`, `LatestOnSpec` |
| `batch.join` | Hash, nested-loop, ASOF/LT, SPLICE, HORIZON, MARKOUT, WINDOW, and UNNEST joins plus runtime filters: `JoinBuild`, `JoinProbe`, `JoinSides`, `BatchAsofJoin`, `BatchAsofSweep`, `BatchSpliceJoin`, `BatchHorizonJoin`, `BatchMarkoutJoin`, `BatchWindowJoin`, `BatchUnnest`, `RuntimeFilter`, `JoinStepRules` |
| `batch.sort` | Parallel sorting, top-N, LIMIT, and ordered merge: `SortedRows`, `SortedInput`, `BatchSort`, `BatchMerge`, `BatchLimit`, `PhysicalParallelMerge` |
| `batch.window` | Streaming, stored, and adaptive window execution: `StreamedWindow`, `StoredWindow`, `AdaptiveWindowInput`, `WindowStream`, `BatchWindowCompiler`, `WindowSteps` |
| `batch.kernel` | `java.lang.foreign` (FFM) bindings to the native Rust batch kernels (`Native*`) |

## Invariants

**I1. A node is immutable once constructed.** Every field of a node is final, or
is set while the planner constructs the node and is never written again. No
method of a node writes the node: `build` reads it and the execution scope only.
A published plan is therefore safe to instantiate on any number of threads at
once, with no lock.

**I2. One build path.** Every execution of a plan, the first included, is built
by `PhysicalPlan.instantiate(scope)`, which builds each node through
`PhysicalNode.instantiate(scope, driver)`. The planners build no object of an
execution while they plan, and no execution takes an object the planning built.

**I3. A build makes no choice.** `build` turns a node and the execution scope
into objects. It chooses no physical strategy, no evaluation mode and no
overload; those are fields of the node. Whatever `build` derives that is not a
field of the node is a pure function of the node and the scope, so every
execution derives the same.

**I4. Facts come from declarative sources.** What the planners and the pipeline
read of a node before any execution exists - its output metadata, its traits,
whether it defers its projection, whether it waits for WAL progress - is
computed from the logical plan (`OutputSchema`, `BoundExpression` and its
flags, the `FunctionFactoryDescriptor` of a call) when the node is constructed,
never read back from a built object.

**I5. Compiled artifacts are plan-scoped caches.** The classes of generated
bytecode and the calls that lowering resolves for an implicit conversion are
keyed by their content and held by the plan. Any build may fill a cache, the caches are thread-safe, and a hit gives
the same result as a miss: they make later builds cheaper and never change what
a build produces.

**I6. EXPLAIN shows the nodes.** The explain tree of a plan is a view of its
nodes, so it shows what every execution runs.

**I7. Every plan is reusable.** A node of a scan holds the recipe of its runtime
interval bounds, so an execution builds its own bounds from the plan; no plan is
generated again per execution.

## Order of rows

`DeliveryPlanning` walks the logical plan once, before any node exists. Down, it
passes what the consumer of each plan requires of the rows, a `BatchDelivery`:
in order, in any order with a token of each row's place, or in any order. Up, it
returns how much of the order of a serial execution the rows have, an
`OutputOrder`:

- `TOTAL`: every row has a place among all the rows. A table's rows, a sort, an
  aggregate of one group, and a join that probes with such rows have it.
- `NONE`: the groups of a GROUP BY whose rows do not arrive in the order of a key.

A plan delivers in the order its consumer requires only when the rows actually
have `TOTAL` order. A gather then restores the order of the scan or of the probe.
Otherwise it hands over batches as they arrive, and its EXPLAIN note says why:
the consumer "reads no order", the rows have none ("as its input has no order"),
or the join keeps none ("as the join's rows keep no order").

A sort on several drivers needs no gather below it (`SortedInput`): each driver
keeps the place of its rows, their morsel and their number in it, and rows of
equal keys go by it. Its rows have the order `TOTAL` again, a slice of which is a
morsel of the drivers above.

No delivery restores the order of errors (`BatchDelivery`): an execution raises
any error of the rows its result reads. Within a batch, `BatchOperator#deferRowError`
and `ColumnBuffer#appendError` still ensure a consumer under a LIMIT never sees
an error from a row past the limit.

### Groups

The Rust kernels find the groups (`kernel/group`), in one of three operators:

- **Group By** (`HashGroups`): each driver finds the groups of its rows, then the
  drivers merge them by hash partition, and any driver returns the groups of a
  partition ("merges partial groups"). Nothing gathers rows or notes first
  occurrences, so the groups come in no order. A GROUP BY promises none, to a
  client or a LIMIT either, as the legacy engine's parallel one promises none;
  only an ORDER BY gives one.
- **Stream Group By** (`StreamGroups`): the rows arrive in the order of a key
  (`AggregatePlan#getStreamKeyIndex`), as those of a table do by a floor of its
  timestamp. Each driver returns the groups that no other morsel can add to, and
  hands those at the edges of a morsel to the driver of the next one, so no table
  holds more than a value of the key. The groups keep the order of that key, as the
  plan above may rely on it. A SAMPLE BY is the same operator behind a stage that
  finds the bucket of each row.
- **DISTINCT** (`BatchDistinct`): under a LIMIT the first rows of the groups go out
  as they come, and the input ends with the last row that the LIMIT reads.

Every aggregate has a Rust kernel. A plan with one that has none, such as a
function of an extension, does not compile (`BatchAggregateCompiler#withKernel`).

A keyed GROUP BY does not promise the last digits of its floating-point results. A
sum, an average or a statistic of a DOUBLE or a FLOAT rounds differently as its
partial states merge in another order, and the drivers do not fix that order
(`BatchAggregateCompiler#isRounded`).

An aggregate without keys promises more: it returns the same digits whatever the
number of drivers, as it merges the states of its morsels in the order of the scan
(`GroupSpec#isMorselOrdered`). Over a join, that holds as long as no row finds several
rows of the build, as these come in the order in which the drivers built them. An
aggregate that depends on the order of its rows for more than rounding, such as `first()` or `string_agg()`, compares or sorts by the
tokens of its rows, in any operator.

## Shared results

Several places of a plan may read the rows of one sub-query, which an execution
computes once. Its drivers hand each batch to all readers as they compute it
(`HandedOutRows`): the last stage of driver `d` runs the stages of driver `d` of
every reader over the batch, into the reader's own local sinks. Nothing is
copied, and the readers end the input together once none needs more of it.

A reader that collects its rows can take them so, unless it waits for another
reader: a probe waits for its build, and groups that a query compares to their
maximum wait for it. `PipelineGraph` holds the pipelines of the plan and what
each waits for. The drivers hand a result out when the pipelines of its readers
and its own, taken as one, do not wait for themselves. Otherwise they store
it (`StoredRows`), as they do when

- a reader puts rows out rather than collects them, or reads them as one stream
  in order;
- a stage of a reader keeps batches, as a window does whose drivers take turns,
  or decodes frames that it looks up (`PhysicalOperator#keepsBatches`);
- a reader is a branch of a UNION ALL, an input that an execution may not open,
  or a side of a join whose build each execution chooses;
- a serial stage computes the rows.

EXPLAIN says at the shared result which of the two an execution does.

The first row waits for the builds of all readers, as the drivers run the stages
of each. So a reader whose rows nothing reads, such as the second branch of a
UNION ALL under a LIMIT that the first one fills, still has the others wait for
its build. The plan cannot tell where a LIMIT stops, and a result that is stored
for such a reader costs all of them a copy.

## EXPLAIN ANALYZE

EXPLAIN ANALYZE builds an execution of the plan for itself, runs it to its end
on the thread that asks for the plan, and shows two more columns and the time of
the run:

- **Rows**: the rows the operation put out, over all its drivers. A partial
  aggregate puts out its groups, once per driver that found them. An operation
  that a LIMIT ends early shows the rows it had put out by then, and a scan that
  only tells its row count shows 0, as it reads none.
- **Time**: the time the threads worked for the operation, without the
  operations below it and without waits, summed over the threads, so it can
  exceed the time of the run. An operation that a stage evaluates together with
  the one above it, such as the sort of a FILL, shows no time of its own, and
  the table that a join looks up by frame shows neither rows nor time: the join
  reads its frames itself.
- **Total time**: from the open of the execution to its end, without the
  compilation of the query.

`PlanAnalysis` holds the numbers. It names an operation by its node in the
explain tree, and `PhysicalNode` ties the objects of an execution to those nodes:
the node of its topmost label, or of its input or of the operation above it for
a physical node that shows no label (`PhysicalNode#joinNext`). So an operator does not
know that it is measured. The code that runs it counts and times around it, once
per batch: `StageMeter` for the source and the stages of a pipeline,
`SegmentRows` and `SegmentScheduler` for the preparations of a segment,
`JoinBuild` for one that a single driver collects, `QueryTaskGroup` for the
tasks. Only what an operator keeps rather than puts out it has to tell: the
groups of a partial aggregate, the matches of a join that a count reads, and the
rows of a table that a join copies.

The analysis reaches this code through the context of the execution
(`CursorContext`). Any other execution has none there, reads no clock, and pays
a check of a null field per stage and batch.

## Status

| Invariant | Status |
|---|---|
| I1 | met: every field of a node is final, or set while the planners construct the plan: a consumer of a segment asks it for the frame row ids of its scan, for its table scan or to yield after each step (`PhysicalSegment`), and a plan fixes the frame split of a scan (`PhysicalTableScan#fixFrames`), as the planners describe the consumer, before any build, and the plan chooses how the readers of a shared result get its rows once all of them are described (`SharedResults#chooseDeliveries`); once the plan is described whole it builds its first execution, and from then on each of those setters fails an assertion (`PhysicalNode#checkDescribing`, and `isDescribed` of the read path of a scan, see `ReadPathPolicy`) |
| I2 | met: no planner builds an object of an execution. A scan's runtime intervals extract at planning only to record their template, with sub-queries that stand in (`FunctionInstantiator#beginSubqueryStandIns`); the generation of a sub-query generates its plan alone (`BatchPlanGenerator#prepareSubquery`), which every execution of the parent instantiates, and the planner of a node that reads a sub-query, such as the keys of an index read or the bounds of runtime intervals, claims that plan for the plan's sub-queries (`SubqueryCatalog#claim`), so EXPLAIN shows it under the first node that reads it; the generation asserts that no plan is left unclaimed, which an execution would have to build on its own (`SubqueryCatalog#hasPlans`); the factory that the binding of a table function created to type the call stays with the binding (`TableFunctionSources#peekSourceFactory`), and the first build of the source takes it from there rather than create another |
| I3 | met: the routing of each node (row count only, interpolation) is a field decided as the planner constructs it; a build lowers its expressions under the node's plan data, so the lowering is a pure function of the node |
| I4 | met for the nodes: the aggregate, window, fill and window join families lay their metadata, symbol tables and traits out from the logical plan as the planner constructs them, and each build asserts that it built what the node declares (`PlanMetadata#isLaidOutAs` and `#isComputedAs`, `PhysicalOperator#describes`). Met for expressions: the planner decides the facts it reads of an expression without creating a function, the node records them, and each build follows them and asserts that it lowered to the same, see "Planning facts of expressions" |
| I5 | met: generated classes and resolved calls are plan-scoped caches |
| I6 | met: each node holds the labels it shows (`PhysicalNode#show`), and `PhysicalPlan` takes the explain tree, for the first EXPLAIN that asks for it, from a walk of the nodes (`PhysicalSource#explain`, `PhysicalOperator#explain`), in which a pipeline shows its source, then its operators, a segment its scan, then its driver stages on its workers and its gather, and a join its probe input, then its build or slave, while a scan renders its read path and a segment its choice and adaptive index from their own fields |
| I7 | met: a scan of runtime intervals holds their template, or, for bounds no template records, the extraction itself, which each execution runs again (`ExecutionScope#extractIntervals`); no plan is generated again, and `PreparedBatchPlan` takes no lock |

### Planning facts of expressions

A node whose operator evaluates expressions needs facts of them before any
execution exists: whether they read ahead, whether a predicate reads values of
the execution, whether an input's column can move to the consumer as it is. They
come from two places:

- **The bound expression.** `BatchFallibility` says what can fail and what may
  run ahead of its consumer, from the factory of each call, its scalar operation
  and the types of its operands. The flags of a `BoundExpression` say what the
  value depends on.
- **The program.** `ExpressionPlanData` keeps the `NativeExpression`s of a node:
  the programs of the Rust expression engine that compute its expressions. The
  planner or the first build that needs one creates it, and every later build of
  any execution, on any thread, reads the same one. A program is the lowering's
  only result, so no second form of a choice exists that could drift from it.
  Creating it creates no function: a part that needs one, such as a value only a
  function computes or the cursor of a sub-query, is a slot, which the execution
  fills as it opens (see `../rust-expressions.md`).

An expression that a consumer reads value by value, such as a lazily read result
column, has no program: the instantiator builds its function.

## Adding an operator

Take `PhysicalLimit` and `BatchLimit` as the model of a small one.

1. **The rule of the plan.** `BatchStageRule` holds, for each logical plan of one
   input, how it lowers, what EXPLAIN shows, what it requires of the order of its
   input, and whether the drivers of a scan can run it. An operator that reads its
   input in order says so there (`requireOrdered`); the gather below it follows.
2. **The physical node**, a `PhysicalOperator`: the choices of the planner, in
   final fields. `build` creates the operator of one driver from them and the
   scope, and frees what it created when it fails.
3. **The traits** (`BatchTraits`): how the output rows map to the input rows, and
   each further fact by name. An operator that declares nothing is `BLOCKING`,
   which is always correct and only costs optimizations. Declare that the operator
   can read ahead or replay only when no row has an effect a user can observe.
4. **The operator**, a `BatchOperator`. `execute` consumes the input batch or
   returns `HAVE_MORE_OUTPUT` and gets the same batch again. A value it computes
   goes to buffers of the output view, which bounds them by the memory limit. It
   keeps input rows past a call only by copying them, or with `retainsInput`. It
   returns `INPUT_DONE` as soon as no further input can change its output.
   `beginOpen` starts an execution and `release` ends it, whatever failed before.
5. **Errors.** A row that fails becomes the error of its cell
   (`ColumnBuffer#appendError`), or ends the batch before it
   (`BatchOperator#deferRowError`), so a query raises the first error in row order,
   and none for a row that nobody reads. When the operator evaluates something that
   can fail, `BatchFallibility` has to know.
6. **Tests** against the LEGACY engine in `BatchEngineTest`: parallel and serial,
   with batches of one row, under a LIMIT, executed twice, and with a memory limit
   that makes it fail.

A change that breaks an invariant on purpose says so in the table under Status,
with the node and the fix.
