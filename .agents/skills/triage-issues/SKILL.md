---
name: triage-issues
description: 'Triage recent apache/iceberg-python GitHub issues (and, with --include-prs, open bug-fix PRs that have no issue) by how likely real users are to hit them in production and how much damage they cause, separating critical issues from contrived edge cases such as those produced by automated or AI-assisted fuzzing. Returns a tiered report (Critical, Worth fixing, Deprioritize, Not a bug) with a one-line reason per issue. Use when asked to triage, rank, or prioritize the PyIceberg issue backlog or a set of issues.'
---

<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# triage-issues

Rank issues by real-world impact: the likelihood that a normal production workload triggers the issue, multiplied by the severity of the outcome. A correct repro is not evidence of frequency. This skill decides priority, not validity; to check whether a claim is true, read the code.

## Input

One of:

- A count of recently opened issues (default: the 50 most recent open issues).
- A date range, label, or explicit list of issue numbers.

Fetch with `gh`, which excludes pull requests:

```bash
gh issue list -R apache/iceberg-python --state open --limit 50 \
  --json number,title,labels,milestone,createdAt,author,comments,body
```

Use `--search "created:>=YYYY-MM-DD"` for a date range. Write the result to a file and read it from there; the bodies are long. For any issue that ranks Critical or Worth fixing, read the full body and comments before finalizing with `gh issue view <n> -R apache/iceberg-python --json body,comments`; outside a terminal, `--comments` prints only the comments.

With `--include-prs`, also triage open pull requests, because not every bug fix has an issue. Fetch the same count or date range:

```bash
gh pr list -R apache/iceberg-python --state open --limit 50 \
  --json number,title,labels,milestone,createdAt,author,isDraft,body,closingIssuesReferences
```

- [TRI-0.1] A PR that references an issue in the triaged set, through `closingIssuesReferences` or a `#n` in its body, isn't ranked on its own. Add it to that issue's line as the open fix.
- [TRI-0.2] Rank a PR without such an issue by the bug it fixes, using the same criteria as for issues. Read its description and diff (`gh pr diff <n> -R apache/iceberg-python`) to work out the trigger and the outcome; the description may overstate either.
- [TRI-0.3] Don't rank PRs that fix no bug, such as features, refactors, dependency bumps, docs, or test-only changes. Report only their count.

## 1. Likelihood of the trigger

- [TRI-1.1] List the preconditions each repro needs, and classify each one as routine or unusual. Unusual preconditions multiply: one can still be realistic, but three stacked together almost never happen in production.
- [TRI-1.2] Routine preconditions include: scans and writes with common predicates (ranges, equality, `IN`), `append`, `overwrite`, `dynamic_partition_overwrite`, `delete`, and `upsert`, Arrow conversion of results (`to_arrow`, `to_pandas`, `to_duckdb`, `to_daft`), nullable partition columns, standard maintenance (`expire_snapshots`), format version upgrades (`upgrade_table_version`), schema and partition evolution in their usual forms (`update_schema` add column or widen type, `update_spec` add or replace a partition field), importing existing Parquet files (`add_files`) or registering an existing table (`register_table`), concurrent writers from separate processes, and the default configuration of each catalog (REST, Hive, Glue, DynamoDB, SQL, BigQuery metastore) and of the pyarrow- and fsspec-based IO.
- [TRI-1.3] Unusual preconditions include: swapping column names, names that differ only in case, column names that collide with reserved or metadata column names, renaming something and reusing the old name, repeating an operation after the snapshot it depended on expired, combinations of sort order and partition transforms that contradict each other, Arrow types that only hand-built arrays produce (`large_*` types, dictionary-encoded or chunked arrays, fixed-size lists of structs), and non-default properties set only to reach the bug.
- [TRI-1.4] Scale by exposure. A bug in a default code path (the REST catalog, the pyarrow and fsspec IO backends) outranks one that needs a specific catalog, storage backend, Python or pyarrow version, or opt-in property.

## 2. Severity of the outcome

- [TRI-2.1] Rank outcomes, most severe first:
  1. Silent data loss, deleted rows coming back, or a table that no reader or writer can use any more.
  2. Silent wrong scan results.
  3. Loud failure that blocks a critical operation (writes, commits, maintenance) with no workaround.
  4. Loud failure with a workaround (reloading the table, a different name, a different option).
  5. Wrong values in `inspect` output, snapshot summaries, or CLI output only.
  6. Minor performance regressions, log noise, packaging problems.
  7. Test or CI only.
- [TRI-2.2] Severity alone doesn't make an issue critical. Critical needs both a likely trigger and a severity of 1–3. A severity-1 outcome behind a contrived trigger goes to Deprioritize, and the reason must say what makes the trigger contrived.
- [TRI-2.3] Classify a performance problem by its operational impact. An OOM, unbounded memory use while materializing an Arrow table, or a routine operation that becomes unusable can be severity 3; a minor slowdown stays severity 6.
- [TRI-2.4] Within a severity level, rank outcomes that can't be undone, persistent corruption, and failures that need manual recovery above transient failures that recover automatically or have a safe workaround.
- [TRI-2.5] Rank a security issue by its impact and exploitability within the threat model in [`SECURITY-THREAT-MODEL.md`](../../../SECURITY-THREAT-MODEL.md). Critical needs a realistic exploit with serious consequences.

## 3. Provenance

- [TRI-3.1] Treat signals of a real incident as evidence of frequency and move the issue up: a named deployment (catalog, engine or pipeline, platform), a `pyiceberg` release from PyPI that has been running for a while, "we encountered", stack traces from a real run, or an issue that other users confirm in comments.
- [TRI-3.2] Treat signals of a synthetic repro as neutral, not as a reason to dismiss: minimal Python scripts built from unusual steps, one template across many issues, "reproduced on main at `<hash>`", or many issues from one reporter in a few days. Let the trigger likelihood decide.
- [TRI-3.3] Don't name or characterize individual reporters in the report. Describe the pattern ("N issues from one reporter in the same template") only when it explains why a group was deprioritized.

## 4. Timing

- [TRI-4.1] Move up a regression in the newest PyIceberg release, or one that only appears with a common Python or pyarrow version; users upgrading will hit it.
- [TRI-4.2] Move up a regression introduced on `main` since the latest release; fixing it before the release avoids shipping it.
- [TRI-4.3] Don't move up an issue only because its fix already exists on `main` and just needs a backport. Backports happen only for a planned patch release. Only the latest patch release counts: among the open milestones named `PyIceberg X.Y.Z` with `Z > 0` (`gh api 'repos/apache/iceberg-python/milestones?state=open&per_page=100' --jq '.[] | "\(.title) \(.html_url)"'`), take the highest version, and treat it as planned only if `gh api repos/apache/iceberg-python/git/ref/tags/pyiceberg-X.Y.Z` returns 404. Ignore older patch milestones. A backport targets that release when the issue, its fix PR, or a backport PR carries the release's milestone (the `milestone` field; for a linked PR, `gh pr view <n> -R apache/iceberg-python --json milestone`). Rank the issue by the usual criteria either way. If the backport targets the planned patch release, name that milestone in the reason. Otherwise, note that the fix is on `main` and waits for the next release; only for a severity-1 outcome (TRI-2.1) add that it may justify a patch release for an older line.
- [TRI-4.4] Move up issues in features that an upcoming default change will expose to more users, such as format version 3 becoming the default for new tables.
- [TRI-4.5] Use the cost of a fix only to break ties within Worth fixing and Deprioritize.

## 5. Verification

- [TRI-5.1] For every issue ranked Critical, check the central claim against the code on `<upstream>/main` and cite the `file:line` you read. `<upstream>` is the remote that points at apache/iceberg-python (`git remote -v`). Run `git fetch <upstream> main` first, then read files with `git show <upstream>/main:<path>`, not from the working tree, which may be another branch or a stale `main`. If the code contradicts the claim, move the issue down and say why.
- [TRI-5.2] When pyarrow, pandas, DuckDB, or another frontend might mask a core bug (for example by casting an array before comparison, dropping null rows, or evaluating a filter itself instead of leaving a residual), say whether you checked. Don't assume the frontend protects users.
- [TRI-5.3] Group duplicates and issues with the same root cause, and rank the group once by its most severe member.
- [TRI-5.4] Read only. Don't comment on, label, assign, or close issues or PRs, don't review PRs, and don't open PRs. Post nothing to GitHub without explicit approval of the exact content; follow the `GitHub Write Approval` rules in `AGENTS.md`.
- [TRI-5.5] Assign a confidence to each Critical and Worth fixing entry, independently of its priority. High: code or production evidence supports both the trigger and the outcome. Medium: a credible repro with plausible production exposure. Low: important assumptions about the trigger or the outcome remain unverified. Don't let confidence decide the tier.

## Output

Start with the range triaged (issue numbers and creation dates; with `--include-prs`, also the PR range and the count of PRs left unranked under TRI-0.3) and, if one applies, a one-sentence note on a pattern that explains a group of rankings.

Then four sections. Within each section, order issues by priority. Give each issue its number, a short title, and one line of reasoning naming the trigger and the outcome. Prefix PRs ranked on their own with `PR` (for example `PR #4795`).

After each number, list in brackets the rule IDs that decided its tier: the trigger rule (TRI-1.x), the severity rule with its level (`TRI-2.1:3`), and any provenance, timing, verification, or grouping rule that moved it (TRI-3.x, TRI-4.x, TRI-5.x), for example `[TRI-1.2, TRI-2.1:1, TRI-4.4]`. In the Critical table, put them in a `Rules` column. In Deprioritize, put the IDs shared by a group on its label, and only the IDs that differ after an individual number. Unranked PRs (TRI-0.3) and Not a bug entries need none.

Write every issue and PR number as a Markdown link, everywhere in the report, including grouped lines and tables: `[#4811](https://github.com/apache/iceberg-python/issues/4811)` for issues and `[#4795](https://github.com/apache/iceberg-python/pull/4795)` for PRs. Link a named milestone to its page, the `html_url` field of the milestones API.

- **Critical**: likely trigger and severity 1–3. Use a table with `#`, `Issue`, `Rules`, `Confidence`, `Why it matters`.
- **Worth fixing**: severity 1–3 behind a narrower but realistic trigger, or severity 4 on a common path. End each line with its confidence (TRI-5.5).
- **Deprioritize**: contrived triggers, or severity 5–7 however common the trigger. Group by reason (unusual naming, rare sequences, metadata surfaces only, theoretical semantics, polish, tests and CI) with the issue numbers on one line per group.
- **Not a bug**: proposals, spec questions, and tracking issues. Note any that change the priority of other issues.

Finish with one sentence stating which Critical claims were verified against the code and which were not.
