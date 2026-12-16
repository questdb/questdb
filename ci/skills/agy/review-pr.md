=== frontmatter
---
name: review-pr
description: {{description}}
---
=== harness-note
> Harness note: this skill runs inside **Antigravity (`agy`)**. Use `run_command` for
> read-only `gh`, `git`, `rg`, `fd`, `grep`, and `find` commands (when `rg` or `fd` is
> not installed, use `grep` or `git grep` and `find`), `read_file` for source inspection,
> `write_file` only for temporary shared input files under `$TMP`, and fresh-context
> `review-reader`, `review-prober` and `risk-assessor` subagents
> (`.agents/plugins/questdb/agents/`) through `invoke_subagent`. Do not edit repository
> files or push. Build and run tests only in the review's scratch worktrees (Steps 1 and
> 3b), never in the user's working tree. Shell variables and working directories do not
> carry over between `run_command` calls, so write each value a step records, such as
> `$BASE`, `$WT` or `$TMP`, literally into later commands. Commands that need network
> access (such as `gh` and `git fetch`) may fail inside the terminal sandbox; rerun only
> the blocked command with `BypassSandbox: true`, keeping local searches, builds and
> tests sandboxed. When run as `/review-pr <args>` (or `/questdb:review-pr <args>`),
> treat `<args>` as `$ARGUMENTS`.
=== model_example
<model ID>
=== model-id
Take the model from this conversation's transcript, never from memory: models misstate their own name and version.

```bash
jq -r 'select(.type == "PLANNER_RESPONSE" and .model) | .model' \
  "$ANTIGRAVITY_APP_DATA_DIR/brain/$ANTIGRAVITY_CONVERSATION_ID/.system_generated/logs/transcript.jsonl" \
  | tail -1
```

If it prints no model, write `model unknown`.
=== spawning
Steps 3, 3b and 3c use fresh-context subagents defined in
`.agents/plugins/questdb/agents/<role>.md`, launched through `invoke_subagent` with
`Model: "inherit"` and `Workspace: "inherit"` (the skill creates its own scratch
worktrees in `$TMP` with no dot in their path, so keep `Workspace: "inherit"`). Check
`Available subagents` for `review-reader`, `review-prober` and `risk-assessor` (or their
`questdb`-prefixed names if the plugin loader namespaces them) and pass that exact
`TypeName` to `invoke_subagent`. If a role is not in `Available subagents`, register it
once for the session with `define_subagent` using the description and body from
`.agents/plugins/questdb/agents/<role>.md` (setting `EnableWriteTools: true` so it can
run shell commands). Give each subagent a distinct `Role` naming its assignment (such as
`"Correctness & bugs"`, `"Falsifier: C1"`, or `"Risk assessor: F1"`).

Step 3 uses `review-reader` agents, one task per role. Discovery reads code and runs
nothing: a `review-reader` uses its shell only to read and search. Step 3b uses
`review-prober` agents, one per atomic candidate: read-only reviewers with a shell that
run the probes the evidence rules ask for. Give each falsifier, in its task, a budget of
about 30 minutes: a probe that needs longer reports what it has and marks the rest
`unknown`. Step 3c uses `risk-assessor` agents, one per finding it rates.

Launch each step's subagents in parallel in one turn, then end the turn without calling
more tools so the system wakes you as each subagent replies (never poll
`manage_subagents` or schedule timers). Wait until every subagent launched for a step
has replied before moving to the next step.
