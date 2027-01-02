# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with
code in this repository.

## Project Overview

QuestDB is an open-source time-series database written primarily in zero-GC Java
with native C/C++ libraries for performance-critical operations. It features
column-oriented storage, SIMD-accelerated vector execution, and specialized
time-series SQL extensions.

## Coding guidelines

Java class members are grouped by kind (static vs. instance) and visibility.

Use modern Java features:

- enhanced switch
- multiline string literal
- pattern variables in instanceof checks

However, the java-questdb-client module targets Java 8, as its own CLAUDE.md
says. When writing code in the client module, use only Java 8 features.

Whenever dealing with column data, results of expressions, SQL statements, etc.,
always consider what the behavior should be when something is NULL. Be careful
to distinguish NULL as a sentinel value for "not initialized yet" vs. an actual
NULL value.

When choosing a name for a boolean variable, field or method, always use the
is... or has... prefix, as appropriate.

**Log messages must use strictly ASCII characters.** QuestDB's log
infrastructure does not reliably render non-ASCII (e.g., em dashes, curly
quotes, Unicode symbols). Use only plain ASCII punctuation in all `LOG.info()`,
`LOG.error()`, etc. calls.

Use `ObjList<T>` instead of `T[]` object arrays. `ObjList` is QuestDB's
standard resizable list and integrates with `Misc.freeObjList()` /
`Misc.freeObjListIfCloseable()` for resource cleanup.

**Code must work identically with `-ea` and `-da`.** Never put side effects
inside `assert`, and never rely on `assert` for input validation, bounds checks,
error handling, or control flow — under `-da`, assertions do not run. Conversely,
every `assert` condition must hold on all valid paths so `-ea` never trips on
legitimate execution.

**Avoid editing widely-used utility methods.** Never assume a truncated grep
shows all callers; check the full call-site count first. When changing behavior
for a specific caller or edge case, make the change at the call site (or add a
new helper/overload) instead of altering a shared utility's contract. If the
utility method itself is genuinely buggy, inspect every call site without
truncation to confirm none depend on the old behavior, and run tests covering
all affected call sites.

**Keep all production code high-performance, not just per-row paths.** Do not
write avoidable `O(N^2)` algorithms, multi-pass traversals where a single pass
works, or avoidable allocations (temporary collections, `String` copies,
boxing, capturing lambdas) anywhere in production code — including SQL
compilation, parsing, DDL, metadata, storage, and protocol layers. Reuse
existing buffers/sinks (`StringSink`, `CharSink`, `ObjList`, pools) and
`io.questdb.std` data structures wherever practical.

### QuestDB's SQL dialect

- QuestDB supports multidimensional arrays (e.g., `DOUBLE[]`, `DOUBLE[][]`).
  Dimensionality is encoded in the column type itself, so `DOUBLE[]` and
  `DOUBLE[][]` are distinct column types.
- QuestDB supports the expr::TYPE syntax for casts. Always prefer it to
  CAST(expr, type)
- QuestDB supports underscores as thousands separator: 1_000_000. Always use
  them in numbers of 5 digits or more, and always have that in mind when writing
  implementation code. `Numbers.parseInt()` / `parseLong()` already support
  underscore separators.
- Standard (non-Delta) tables do not support DELETE; QuestDB Enterprise
  supports predicate `DELETE FROM <table> WHERE ...` on Delta tables. On
  non-Delta tables, rows can only be soft-deleted through application logic
  rules (such as a "deleted BOOLEAN" column) or dropped by partition.
- QuestDB does support ALTER TABLE DROP PARTITION to mass-delete data.

### Error Position Convention

`SqlException.$(position, msg)` — the position should point at the specific
offending character, not the start of the expression.

## Testing

Write the tests while developing the change; do not leave test cases for review
to discover. A change is done when it meets every rule below that applies to it.
The `fix-pr` skill enforces these rules item by item; work done without it
follows the same rules.

Before writing code, list the behavior the change adds or alters and go through
the dimensions below: each one that applies needs tests, and each one you skip
needs a one-line reason. Write the failing tests first.

Expected results come from an independent source: the specification, plain
Java or `BigDecimal` arithmetic, PostgreSQL or DuckDB behavior, documented
QuestDB semantics, or a reference query. Never run the code under test and
paste its output into the expectation.

### What exhaustive means

1. **Values.** Test functions, operators, arithmetic and casts with every value
   class of every argument type: NULL, zero, negative, positive, the smallest
   and largest values and one step inside each, overflow, and the type's special
   values. Pass each value as a constant, a column and a bind variable; constant
   folding and runtime evaluation must agree (`AbstractFunctionFactoryTest` can
   call a function either way). QuestDB specifics:
   - INT and LONG store NULL as their smallest value (`Numbers.INT_NULL`,
     `Numbers.LONG_NULL`): the smallest real value is MIN+1, and MIN must
     behave as NULL.
   - DOUBLE and FLOAT store NULL as NaN; test +/-Infinity, -0.0 and the
     smallest positive value separately.
   - DECIMAL: maximum precision and scale, rounding at the last digit, overflow.
   - TIMESTAMP and DATE: before 1970, far future, microsecond vs nanosecond
     precision, leap days, DST transitions in time-zone functions.
   - Strings: empty vs NULL, multi-byte and 4-byte UTF-8, invalid UTF-8, very
     long values.
2. **Types.** Test every column type the feature accepts, not only the common
   ones: SYMBOL, VARCHAR and STRING, CHAR, UUID, IPv4, LONG256, GEOHASH, each
   DECIMAL width, arrays.
3. **Lines, branches and conditions.** Run the tests written for the change
   with coverage (`ci/diff_coverage.py`, below), read the lines, branches and
   conditions that never ran, and add tests that reach them; repeat until
   everything runs. Coverage that only an unrelated test provides does not
   count. A line that cannot run is proven unreachable and guarded with an
   assertion.
4. **Every test can fail.** Write each test before the code it covers and see
   it fail. Assert the exact expected result - the rows, the value,
   the error message and position, the resulting state - never only that
   something ran or did not throw. A test added to reach an uncovered line
   asserts what that line does, so that breaking the line fails the test.
5. **Failure paths and misuse.** Test what a careless or hostile user does:
   - input: wrong type, out of range, empty, huge, malformed;
   - sequence: operate on a dropped, renamed, altered or truncated table; reuse
     a compiled query after TRUNCATE, ALTER, new data or new bind values;
     repeat the operation; cancel it at each stage; disconnect mid-stream;
   - environment: failing file operations (`TestFilesFacadeImpl` overrides),
     the per-query memory limit (`*MemoryTrackerTest`), fault injection in the
     query fuzzer (`-Dquestdb.fuzz.faults`).

   After each failure, assert the error, that nothing leaked, and that the
   table or connection still works.

   Hostile input must not crash or hang the server or exhaust its memory or
   other resources. Fix such a failure in the change that introduces it.
   Report the rest - pre-existing ones, and those `review-pr` sends to its
   Adjacent findings instead of blocking the PR - only as issues in
   `questdb/questdb-enterprise` with the label `crash`, never in a public
   repository, issue or comment: they show how to take a server down.
6. **Parsing and error messages.** Test every input the parser rejects with
   `assertException(sql, position, message)`: the position points at the
   offending character and the message tells the user what was expected.
   Cover missing, extra and wrong tokens, unterminated strings and brackets,
   keywords used as names (quoted and unquoted), letter case, comments and deep
   nesting. SQL that is stored and parsed again (views, materialized views)
   needs a round-trip test.
7. **Execution modes.** The same SQL takes different physical paths. Test each
   one the change can reach: WAL and non-WAL tables (`WalMode`), out-of-order
   and in-order writes, JIT on and off, parallel and serial execution, native
   and parquet partitions, indexed and non-indexed symbols, partitioned and
   non-partitioned tables, columns added after data exists.
8. **SQL contexts.** Test a new or changed SQL feature in every context that
   applies: as a subquery and as a CTE; on both sides of each JOIN type; under
   GROUP BY, SAMPLE BY, LATEST ON and window functions; with ORDER BY and LIMIT,
   including negative LIMIT; with WHERE on indexed and non-indexed symbols;
   with bind variables; inside UNION, EXCEPT and INTERSECT; in a materialized
   view definition and refresh; under EXPLAIN; and as a PostgreSQL wire
   prepared statement executed twice. Write one deterministic test per context;
   combinations of three or more come from the fuzzer.
9. **Data shape and scale.** Empty table and empty partition, a single row, an
   all-NULL column, partition and page-frame boundaries, more data than one
   page frame or row group, and enough distinct keys to make hash maps grow.
   When a configuration property bounds the behavior, test at the server
   default and at its limits, not only at the test default.
10. **Independent oracle.** Check results against something other than the
    code under test:
    - QuestDB-only SQL (SAMPLE BY, LATEST ON, ASOF, LT, SPLICE, HORIZON and
      WINDOW JOIN): compare with an equivalent plain-SQL query through
      `assertSqlCursors(reference, actual)`, or with a simple model written in
      the test.
    - SQL that DuckDB or PostgreSQL also implements: add or extend a
      sqllogictest file for the feature under
      `core/src/test/resources/sqllogictest/test/` (run by `SqlTest`,
      `ParquetTest` and `DedupTest`), and note in the file every place where
      QuestDB deliberately differs. Grow these files feature by feature; do not
      import whole suites.
11. **Fuzzing.** Where a fuzz harness covers the area (storage and WAL in
    `cairo/fuzz` with `FuzzRunner`, queries in `griffin/fuzz/QueryFuzzTest`,
    parsers, protocols), teach its generator the new feature and pin the new
    shapes in a generator-coverage test such as `FilterShapeCoverageTest`. A
    fuzzer finds bugs only in what it can generate. Before opening the PR, run
    it locally with a large budget (`-Dquestdb.fuzz.queries=N` for the query
    fuzzer); CI keeps its small budget.
12. **Concurrency.** Test shared state the change touches under concurrent
    use, forcing the interleaving with latches, barriers or test hooks (never
    `Thread.sleep()`), and add a concurrent fuzz test when the state is complex.
13. **Persistence and compatibility.** Test changes to on-disk state across
    restart and reopen, crash recovery, and upgrade from data written by the
    previous version, including migrations. Test changes to replication or wire
    formats against the real peer (see "Writing tests").
14. **Performance.** A change made for speed, or one on a data path, carries a
    deterministic test of its performance property: the plan shape
    (`assertsPlan`), no allocation per row, or a count of operations, IO calls
    or map resizes. Elapsed time is not a test; measure speed with a JMH
    benchmark in `benchmarks/`, whose results go in the PR body ("Git & PR
    Conventions").

### Test integrity

- Never weaken an existing test to make a change pass: do not shrink its data,
  relax its expected values, delete cases, or switch `.returns(...)` to
  `.returnsOnce(...)`. If an expected value was wrong, the commit that changes
  it says why.
- Random tests seed `Rnd` and print the seeds, so every failure reproduces.
- Tests are deterministic and fit CI's time budget; long runs sit behind a
  budget property such as `questdb.fuzz.queries`.

### Measuring coverage locally

`ci/diff_coverage.py` runs the named tests with coverage and lists the changed
lines, branches and conditions they leave unexecuted: Java through JaCoCo, Rust
through LLVM coverage, including Rust code that Java calls through JNI. Run
the relevant tests once, read what never ran, write tests for it, then measure
only the new tests with `--append`. It adds their coverage to the previous
run's and compiles only the changed files, so a large change never re-runs its
whole test set to check a few new tests.

```bash
# Changes since the merge-base with origin/master, including uncommitted ones
python3 ci/diff_coverage.py --tests 'FooTest,BarTest#testBaz*'
# Add the coverage of newly written tests to the previous run
python3 ci/diff_coverage.py --append --tests FooGapTest
# Re-read the last run: one line per file, or the lines of some files
python3 ci/diff_coverage.py --no-run --summary
python3 ci/diff_coverage.py --no-run --paths core/src/main/java/io/questdb/griffin/Foo.java
# Only the uncommitted changes
python3 ci/diff_coverage.py --base HEAD --tests FooTest
# Rust only, with the unit tests of the changed crates
python3 ci/diff_coverage.py --lang rust --tests none --rust-tests my_module
```

Name the tests written for the change (item 3). After changing production code,
run without `--append` again; the script warns when earlier coverage may be
stale. CI's coverage threshold (lines only) is a floor, not the target. The
first run needs java-questdb-client installed (see "Building") and, for Rust,
the `llvm-tools` component of the qdbr toolchain; the script prints the command
when it is missing.

### Writing tests

- keep tests plain and maintainable. Drive the code through SQL, public APIs,
  configuration, and the existing test helpers and base classes; reuse their
  fixtures, and prefer a parameterized or table-driven test to copies of the
  same test. Never use reflection (`setAccessible`, `getDeclaredField`,
  `Field.set`) to reach or change private state, and never mock internal
  collaborators to assert call sequences. If a path cannot be reached through
  a supported surface, add a small, documented test hook (an overridable
  method or a configuration property) or prove the path unreachable.
- write all tests using assertMemoryLeak(). This isn't needed for narrow unit
  tests that don't allocate native memory, or for a test whose only statement
  is an `assertQuery(...)` chain, which runs its own leak check.
- assert query results with the fluent `assertQuery(query)` builder
  (`AbstractCairoTest.assertQuery(...)`): `assertQuery(sql).returns(expected)`.
  Chain factory-property assertions as the query warrants — `.timestamp(...)`,
  `.expectSize()`, `.noRandomAccess()`, `.sizeMayVary()`, `.ddl(...)`,
  `.mutateWith(...)`, `.withEngine(...)`, `.withContext(...)`. For execution
  plans use `.assertsPlan(...)` / `.assertsPlanContaining(...)` or fold the plan
  into a data assertion with `.withPlan(...)` / `.withPlanContaining(...)`.
- **never use `.returnsOnce(...)` unless the query's projection is genuinely
  non-deterministic across a re-read** — an unseeded `rnd_*` function, or
  time-varying output such as `now()`/`sysdate()`/`systimestamp()`. `returnsOnce`
  skips the second cursor pass and the consistency checks `.returns(...)` adds,
  so for any deterministic query it leaves real bugs untested. Default to
  `.returns(...)`; reach for `.returnsOnce(...)` only with a stated reason that
  the output cannot be stable across two reads.
- **Never assert peer behaviour with a hand-built frame or a fake socket.**
  Server tests must drive the real `java-questdb-client` for anything that
  asserts how a client reacts to server output — close codes, how it treats a
  rejected batch, how far it moves its acknowledged position, and whether it
  reconnects. The client is already on the test classpath and most QWP tests
  import it. A hand-forged frame encodes the contract you *assume* the client
  implements, so it passes even when the pinned client disagrees. If a test
  names a client class in a comment to justify an assertion, it must import that
  class instead. Any change to a wire constant or wire format needs such a test:
  a green OSS build does not otherwise prove the pinned client agrees.
- Fake sockets remain valid for *transport fault injection only* — partial
  sends, `PeerIsSlowToWriteException` resume paths, and malformed frames a
  correct client would never emit. They must never encode what a correct client
  would send in response to the server.
- use execute() to run non-queries (DDL)
- prefer UPPERCASE for SQL keywords (CREATE TABLE, INSERT, SELECT ... AS ... FROM,
  etc.), but mixing cases is acceptable since SQL is case-insensitive
- use a single INSERT statement to insert multiple rows
- use multiline strings for longer statements (multiple INSERT rows, complex
  queries), as well as to assert multiline query results

## Git & PR Conventions

- **PRs are squash-merged. Commit history on a PR branch is throwaway** — only
  the squashed commit message that lands on `master` is preserved. Do not spend
  effort tidying the branch's history: no soft resets to "commit all at once",
  no rewording prior commits, no force pushes to clean up. Adding a fix-up
  commit on top is always fine.
- **Bundle related fixes into one PR; do NOT propose splitting by logic.** With
  many PRs a day, CI is the bottleneck, not review: a full run is long and can
  go red on an unrelated flake. Splitting one branch into N "logically clean"
  PRs multiplies that cost — N× CI time, N× flake exposure, PRs failing on each
  other's flakes, and N× the babysitting to shepherd them all to merge. Default
  to adding the change to the PR/branch already in flight, especially when one
  fix is what makes the other's CI go green. When a branch carries more than one
  fix, give each its own bullet in the PR body instead of opening another PR.
  Only split if the user explicitly asks, or if the changes must merge/revert
  independently.
- **When asked to "send a change to PR #N" / update PR metadata:** push the
  commit(s) to that PR's branch (rebase onto the remote head first if it moved),
  then bring the PR title and body up to date with the branch's net effects.
  Re-running CI on that branch is the validation; do not open a new PR.
- PR titles follow Conventional Commits: `type(scope): description`. The
  description goes to the release notes and must read well on its own, so
  repeat the verb (`fix(sql): fix ...`, not `fix(sql): DECIMAL comparison ...`).
- `feat`, `fix`, `perf` and `docs` titles speak to the user: what they gain or
  no longer suffer, in their terms (SQL, settings, symptoms), with no class
  names or internal mechanisms.
  - Good: `fix(sql): fix wrong results when comparing IPv4 columns in filters`
  - Avoid: `fix(sql): use unsigned comparison for IPv4 in JIT filters`
- `chore`, `ci`, `test`, `build`, `refactor` and `style` titles may be
  technical, but must make the reason for the change obvious. A change users
  can see never takes one of these types. `revert` titles follow the rules of
  the type they revert.
  - Good: `chore(build): speed up builds by recompiling only changed files`
  - Avoid: `chore(build): add incremental compilation to core`
- PR bodies are short: the tandem link if there is one, bullets for the problem
  or feature, then the approach:
  - A tandem change is a pair of PRs, one here and one in
    `questdb/questdb-enterprise`, on branches of the same name. The first line
    of each body links the other PR by number, followed by a blank line:
    - Here: `Tandem: questdb/questdb-enterprise#NNN`
    - In `questdb/questdb-enterprise`: `Tandem: questdb/questdb#NNN`
  - One bullet per net effect, at most 15 words. State what users gain or no
    longer suffer (for a technical type, developers), not what changed in the
    code. Put `Fixes #NNN` on the bullet for that issue.
    - Good: `IPv4 filters with < or > no longer return wrong rows. Fixes #NNN`
    - Avoid: `Use unsigned comparison for IPv4 in the JIT backend`
  - After the bullets, the approach: one to three sentences per fix or
    feature, naming the root cause or the design and how the change
    addresses it.
    - Good: `The JIT compared IPv4 values as signed integers; it now compares
      them as unsigned.`
  - Measure effects against the base branch: fixing a bug the PR itself
    introduced is not an effect. When new commits land, rewrite the bullets
    and the approach from the branch's net effects; never append to the body.
  - Give each regression, tradeoff and breaking change its own bullet, as
    plainly as the gains, and each slowdown its measured size, such as
    `up to 3x slower`. Don't sell: no superlatives, no bold numbers. Known
    bugs the PR ships with are the exception (below).
  - A change made for speed, or one on a data path, adds its JMH results as a
    table: case, before, after, with the slower cases included.
  - Leave out what goes stale as the branch moves: commit hashes, a tandem
    PR's head and submodule pointers included, and counts of tests, files,
    lines or commits. The review records the revisions it reviewed.
  - Nothing else: no test plan, coverage numbers, fuzz seeds, file walkthrough,
    design narrative beyond the approach, or investigation output (probe
    results, "fails without the fix" evidence, lists of covered shapes or
    configs, "Not changed" lists). The code and its tests carry those.
- **A PR may ship with known bugs whose risk is low.** `review-pr` rates each
  bug a change introduces by what a user who hits it loses and how likely
  users are to hit it (its `risk-assessor` agent). A bug holds up the PR when
  its risk reaches `--block-at`, High by default, or when a rule blocks it
  (`review-pr` Step 3c). Each other bug belongs in
  `questdb/questdb-enterprise` with the labels `bug` and `deferred`; keep it
  out of the PR body, comments and every other public place. A tradeoff the
  PR makes on purpose, such as a measured slowdown, still gets its bullet.
- **Agents never file issues on their own.** A skill or agent drafts each
  issue, tells the user which drafts need attention, and files only the ones
  the user approves. A user-invoked skill may still act on the current PR -
  post a review, approve, request changes, comment, label - as its steps say.
  Deferred bugs, crashes from hostile input and security-sensitive bugs go to
  `questdb/questdb-enterprise`, labelled `bug` and `deferred`, `crash`, or
  `security`; when `gh repo view questdb/questdb-enterprise` fails, as it does
  for OSS contributors, their drafts stay in the console.
- Commit titles do NOT use Conventional Commits prefixes. Keep them short (up to
  50 chars) and descriptive in plain English.
- When committing, always include a full long-form description in the commit
  message body (not just the title). Lines in the description can be longer than
  in the commit title: up to 72 characters.
- **`java-questdb-client/` is a separate git repo** (a git submodule). Always
  `cd` into it and commit there independently. Never commit it from the parent
  repo as a submodule pointer update without also committing inside it first.
- Always add GitHub labels consistent with the PR title (e.g., a `perf(sql):` PR
  should get "SQL" and "Performance" labels).
- Common PR labels: `Bug`, `CI`, `Compatibility`, `Core`, `Documentation`,
  `Enhancement`, `Flaky Test`, `ILP`, `Materialized View`, `New feature`,
  `Performance`, `Postgres Wire`, `QWP`, `REST API`, `SQL`, `Security`, `UI`,
  `WAL`, `Windows`, `regression`, `rust`, `storage`.
- Use active voice in commit messages, PR descriptions, and code comments. Name
  the acting subject — a class, method, caller, or component — instead of
  writing "is/are + past participle" constructions.
  - Good: "`determineExportMode()` inspects the compiled factory"
  - Avoid: "The export mode is determined by inspecting the compiled factory"
  - Good: "`setUp()` pre-computes per-column metadata into flat arrays"
  - Avoid: "Per-column metadata are pre-computed into flat arrays at setup time"
  - Good: "The ring queue passes the factory to the exporter"
  - Avoid: "The factory is passed through the ring queue to the exporter"
  - Good: "The materializer converts computed SYMBOL columns to STRING"
  - Avoid: "Symbol columns that are computed are converted to STRING"

## Investigating failures

- **Never dismiss a failure as "pre-existing", "flaky", "unrelated", or "a
  known issue" without actually proving it.** That label is a hypothesis,
  not a conclusion. Treat any red test, red CI job, or surprising log line
  as a live bug to investigate until the evidence — git log, reproduction
  on master, a real timing constraint, an upstream report — forces a
  different conclusion. Only after that proof can the issue be set aside,
  and the proof itself should be reported back so it can be verified.

## Reading code efficiently

Every model request re-sends the whole conversation, so the number of requests
and the size of tool results drive what a session costs.

- When several reads, searches or `git show`s don't depend on each other's
  results, issue them together as parallel tool calls in one turn.
- In a file longer than about 1,000 lines, find before you read: locate the
  code with `rg -n`, then read a window around it with offset and limit, wide
  enough that you won't come back for the neighbouring lines. A read without a
  limit cuts such a file off at the read tool's size cap and returns only its
  start. Read shorter files whole.

## Agent skills

`ci/skills/render.py` generates the PR skills (`review-pr`, `fix-pr`,
`approve-pr`, `reject-pr`) and their review agents for Claude Code
(`.claude/`), Codex (`.codex/`) and pi (`.pi/`). Each skill and agent has one
shared body in `ci/skills/`, `ci/skills/all/` holds the values every harness
shares, such as descriptions, and each harness has a fragment file with only the
text that harness needs. Edit the sources, never the generated files, then run
`python3 ci/skills/render.py`; CI fails when a generated file is out of date.

## Build Commands

### Prerequisites

- JDK 25+ (64-bit) with `JAVA_HOME` set
- Maven 3
- Rust toolchain (version pinned in `core/rust/qdbr/rust-toolchain.toml`)

### Building

```bash
# Build JAR without tests (fastest)
mvn clean package -DskipTests -P local-client

# Build with web console
mvn clean package -DskipTests -P build-web-console

# Build with web console and native binaries
mvn clean package -DskipTests -P build-web-console,build-binaries
```

A build without `-P local-client`, such as `mvn -pl core`, uses the
java-questdb-client installed in the local Maven cache. It may be stale and
result in build errors. Fix this issue with:

```bash
cd java-questdb-client && mvn install -DskipTests && cd -
```

This should install a fresh version into the Maven cache.

**Do NOT add `clean` to that command.** The client commits no native
libraries: `libquestdb` is built from source into
`core/target/classes/io/questdb/client/bin-local/`, which `clean` deletes and a
plain `mvn install` does not regenerate. The resulting jar is missing its native,
and `mvn -pl core test` then fails with hundreds of
`NoClassDefFoundError: Could not initialize class io.questdb.client.std.Os`
across unrelated suites — a failure that looks nothing like its cause.

If the native is already missing (or you changed the client's C sources), rebuild
it before installing. Requires `cmake` and `nasm`:

```bash
cd java-questdb-client/core
export MACOSX_DEPLOYMENT_TARGET=13.0   # macOS only
cmake -B cmake-build-release -DCMAKE_BUILD_TYPE=Release
cmake --build cmake-build-release --config Release
rm -f target/questdb-client-*.jar
cd .. && mvn install -DskipTests && cd -
```

Delete the client jar before the install, as the `rm` above does. `mvn install`
can repackage a jar it finds in `target/` and keep the old `libquestdb` entry, so
the jar in the Maven cache still carries the old native and tests keep failing
with `UnsatisfiedLinkError`.

Do not copy natives out of an older cached jar to repair this. The client's C
sources change between versions, so an older `libquestdb` links against a
different symbol set and fails with `UnsatisfiedLinkError` instead — a different
wall of errors that also does not name its cause.

### Running Tests

Do not run multiple `mvn test` commands in parallel — each invocation builds the
module and they interfere with each other. Run test commands sequentially.

```bash
# Run all tests
mvn test

# Run a specific test class
mvn -Dtest=ClassNameTest test

# Run a specific test method
mvn -Dtest=ClassNameTest#methodName test
```

For repeated runs of core tests, compile through `ci/incremental_compile.py`:

```bash
python3 ci/incremental_compile.py -- test -Dtest=ClassNameTest
```

Maven's compiler plugin recompiles all of core's sources whenever any one of
them changed. The script compiles only the changed sources and the sources that
depend on what changed, so an edit to a method body or a private member compiles
in seconds; when the dependents are a large share of the code, it falls back to
Maven's full rebuild. Add `--verbose` to see what compiles and why.

Every source file must compile to a class of its own name; `SourceFileNameTest`
checks it. A file whose only top-level type has another name, or an empty file,
looks changed on every build and makes Maven recompile the whole module.

### Long-running commands

Run builds and tests in the foreground, and give the shell call a timeout that
fits the job: an hour for a test class is fine. Don't start them in the
background and poll them with `sleep`, `tail` or `grep`: every poll is a model
request that re-sends the whole conversation, while waiting inside one call
costs a single request. To run two jobs at once, such as a probe at head and at
base in separate worktrees, start both in one shell call and `wait` for them.

When a job already runs in the background, or the harness caps a call's timeout
below the job's length, block on the job instead of polling it, in as few calls
as the cap allows, then read its log once:

```bash
while kill -0 <pid> 2>/dev/null; do sleep 10; done
```

### Running QuestDB

```bash
# After building with web console:
mkdir <root_directory>
# Read the JVM module options from the server's start script, so they stay current:
java $(grep -E '^[[:space:]]+--(sun-misc-unsafe-memory-access|enable-native-access|add-opens|add-exports)' core/src/main/bin/questdb.sh) \
  -p core/target/questdb-<version>-SNAPSHOT.jar \
  -m io.questdb/io.questdb.ServerMain -d <root_directory>
# Web console at http://localhost:9000
```

### Building and Validating Rust Code

The Rust crate lives in `core/rust/qdbr/`. Before considering any Rust task
complete, run all four checks from that directory:

```bash
cd core/rust/qdbr
cargo fmt        # Fix formatting
cargo check --all-targets  # Compile all targets including tests
cargo clippy --all-targets  # Lint — zero warnings required
cargo test --lib  # Run unit tests
```

All four must pass with zero errors and zero warnings.

The repository commits no `libquestdbr` binary. Every Maven build of core
compiles it from the current Rust source into
`core/target/classes/io/questdb/bin/<platform>/`, where Java tests load it, so
`mvn -f core/pom.xml test -Dtest=FooTest` runs them against your Rust changes.
With `-DskipNative`, Maven skips that build, and the tests load whatever an
earlier build left there.

For coverage of Rust changes, run `python3 ci/diff_coverage.py --lang rust`
("Measuring coverage locally"), with `--tests` naming the Java tests that call
the code through JNI. Mark a line proven unreachable with `expect()` /
`debug_assert!`.

A panic in Rust code called via JNI aborts the entire JVM with no recovery.
Never use `unwrap()` or `expect()` on data derived from file contents or
external input. Use `Result` / `Option` with proper error propagation (`?`)
instead.

### Building Native C/C++ Libraries

```bash
cd core
cmake -B build/release -DCMAKE_BUILD_TYPE=Release
cmake --build build/release --config Release
# Artifacts go to core/target/classes/io/questdb/bin-local/
```

## Architecture

### Module Structure

- **core/** - Main database engine (all production Java code)
- **benchmarks/** - JMH micro-benchmarks
- **compat/** - Compatibility tests
- **utils/** - Build utilities
- **win64svc/** - Windows service wrapper
- **java-questdb-client** - Java client for data ingestion (legacy ILP and
  QuestDB's QWP)

### Core Package Layout (`core/src/main/java/io/questdb/`)

- **cairo/** - Storage engine: table readers/writers, columnar storage, WAL,
  transactions, partitioning, indexing
- **griffin/** - SQL engine: parser, compiler, optimizer, code generator,
  execution
- **cutlass/** - Network protocols:
    - `pgwire/` - PostgreSQL wire protocol
    - `http/` - REST API and web console
    - `line/` - InfluxDB Line Protocol (ILP)
    - `qwp/` - QWP, QuestDB's own protocol for ingestion and query results
    - `text/` - CSV import
- **std/** - Custom collections and utilities (zero-allocation data structures)
- **mp/** - Message passing and worker queues
- **jit/** - JIT compilation for filters
- **log/** - Logging infrastructure
- **tasks/** - Background job definitions

### Key Design Principles

1. **Zero-GC on data paths**: No allocations during query execution or data
   ingestion. Use object pools and pre-allocated buffers.

2. **No third-party Java dependencies**: Algorithms are implemented from first
   principles for tight integration and performance.

3. **Native code for performance**: SIMD operations, memory management, and
   platform-specific optimizations in C/C++ via JNI.

4. **Column-oriented storage**: Data stored by column for compression and
   vectorized operations.

### Query planners

QuestDB runs SQL through one of two planners. All planner work targets the new
one.

- **New planner: the default path.** `SqlBinder` (`griffin/bind`) binds a
  query into a typed logical plan (`griffin/plan/logical`), `SqlOptimiser`
  (`griffin/optimiser`) rewrites it and plans its physical operators, and the
  generators in `griffin/codegen` build its cursor factories.
- **Legacy planner: a fallback only.** `io.questdb.legacy` (and
  `com.questdb.legacy` in Enterprise) holds the query-model optimiser and code
  generator as of the commit that `legacy/package-info.java` records. It lets
  an operator route queries back to it when the new planner misbehaves, and it
  goes away once the new planner has run stably for several releases.
- **New features and fixes go into the new planner only.** Do not port them to
  the legacy planner, and do not make shared or new code depend on legacy
  classes. A bug that only the legacy planner has stays unfixed.
- **Implement and port changes natively across the new planner's layers.** When
  adding a feature or porting a fix into the new planner, design it for the
  typed logical plan and preserve strict layer boundaries: binding and
  validation belong in `griffin/bind` (using declarative `FunctionFactory`
  contracts rather than constructing runtime `Function` instances), logical
  rewrites and physical operator choices belong in `griffin/optimiser`, and
  `griffin/codegen` emits cursor factories from planned choices without
  re-deriving logical semantics or porting legacy `QueryModel` workarounds.
- **Edit legacy code only to keep it building.** When a change to shared code
  (functions, cursor factories, runtime, storage) breaks the legacy planner,
  adapt it with the smallest mechanical edit.
- **The switch.** `cairo.sql.legacy.planner.enabled` (default `false`) is the
  only way to choose the planner, for the whole server. It is reloadable:
  statements compile with the planner the server names at the time, and the
  select and insert caches key their plans by planner, so a reload never
  reuses a plan the other planner compiled. Tests run on the new planner
  unless they set the property.

### Entry Points

- `ServerMain.java` - Main server entry point
- `CairoEngine.java` - Storage engine core
- `SqlCompiler.java` / `SqlCompilerImpl.java` - SQL compilation
- `TableWriter.java` / `TableReader.java` - Table I/O
