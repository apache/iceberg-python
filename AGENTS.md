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

# PyIceberg — Agent Instructions

Project conventions, architecture, and coding patterns synthesized from PyIceberg developers.

## Security Model

When assessing potential vulnerabilities or calibrating automated security
findings, use [`SECURITY-THREAT-MODEL.md`](SECURITY-THREAT-MODEL.md) as the
authoritative detailed description of this repository's security boundaries,
trust assumptions, and non-boundaries.

## Architecture

PyIceberg is a pure-Python library — it has no separate engine modules. The code
lives under `pyiceberg/`, organized by concern rather than by engine:

- **`schema.py`, `types.py`, `transforms.py`, `partitioning.py`, `conversions.py`**: The table spec core — schemas, types, partition specs, and value conversions. Must stay engine- and catalog-agnostic.
- **`table/`**: Table abstraction, metadata (`metadata.py`), snapshots, refs, sort orders, and the transaction/update machinery (`table/update/`). The commit path lives here.
- **`catalog/`**: Catalog implementations — `rest/`, `hive`, `glue`, `dynamodb`, `sql`, `bigquery_metastore`, `memory`, `noop`. New catalogs subclass the base `Catalog` in `catalog/__init__.py`. Catalog-specific assumptions must not leak into `table/` or the spec core.
- **`io/`**: The `FileIO` abstraction over storage. `pyarrow.py` and `fsspec.py` are the two backends. Never hard-code a storage SDK where `FileIO` exists.
- **`expressions/`**: The expression DSL and its visitors (predicate binding, projection, evaluation).
- **`avro/`, `manifest.py`**: Manifest and Avro read/write — performance-sensitive, partly accelerated by Cython.
- **`cli/`**: The `pyiceberg` command-line interface (Click + Rich).
- **`utils/`**: Shared helpers (`deprecated.py`, `concurrent.py`, `config.py`, `bin_packing.py`, `singleton.py`, etc.). Check here before writing new utility code.

## Coding Conventions

### Style & Typing

- Formatting and linting are enforced by `ruff` via `prek` (pre-commit): line length **130**, double-quoted strings, isort with `pyiceberg`/`tests` as first-party. Run `make lint` — ruff autofixes most issues.
- Full type annotations are required (`ty` checks types via `make typecheck`, and Ruff's `ANN0`/`ANN2` rules enforce annotations). Avoid Any types.
- Docstrings follow the project's pydocstyle config; one-line summaries on public functions. No personal pronouns in comments.
- Use domain-specific exceptions from pyiceberg/exceptions.py for Iceberg-specific error conditions. For invalid arguments/values, ValueError is acceptable. Don't raise bare Exception.
- Comments should be succinct and follow the same style of comments found in the rest of the codebase.

### Visitors

Prefer the existing visitor pattern over hand-written recursion (e.g. `isinstance` chains over `StructType`/`ListType`/`MapType` or `And`/`Or`/`Not`) when traversing schemas or expressions. Subclass the matching base visitor and look at the existing subclasses for examples.

- **Iceberg schemas** (`pyiceberg/schema.py`):
    - `SchemaVisitor` with `visit()`: post-order traversal; `SchemaVisitorPerPrimitiveType` adds one method per primitive type.
    - `PreOrderSchemaVisitor` with `pre_order_visit()`: when the parent decides whether/how to visit children (e.g. `_SchemaCompatibilityVisitor`).
    - `SchemaWithPartnerVisitor` + `PartnerAccessor` with `visit_with_partner()`: walk a schema alongside a partner structure (e.g. `ArrowProjectionVisitor`/`ArrowAccessor` in `io/pyarrow.py`, `SchemaPartnerAccessor` in `avro/resolver.py`).
- **Arrow schemas** (`pyiceberg/io/pyarrow.py`): `PyArrowSchemaVisitor` with `visit_pyarrow()` (e.g. `_ConvertToIceberg`, `_HasIds`). Iceberg-to-Arrow conversion uses `_ConvertToArrowSchema`.
- **Expressions** (`pyiceberg/expressions/visitors.py`):
    - `BooleanExpressionVisitor` with `visit()`: unbound expressions (e.g. `BindVisitor`, `_RewriteNotVisitor`).
    - `BoundBooleanExpressionVisitor`: bound predicates, with one method per predicate type (e.g. `_ExpressionEvaluationVisitor`, `_InclusiveMetricsEvaluationVisitor`, `_ConvertToArrowExpression` in `io/pyarrow.py`).

### Spec Compliance

- The [Iceberg spec](https://github.com/apache/iceberg/blob/main/format/spec.md) is the source of truth. Check changes to metadata, manifests, schemas, partitioning, transforms, or the commit path against it, and cite the relevant section when behavior is non-obvious.
- Changes to the REST catalog (`pyiceberg/catalog/rest/`) must follow the [REST catalog OpenAPI spec](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml).
- Check every change, including catalog work, against the [Java reference implementation](https://github.com/apache/iceberg). Where the spec is ambiguous or silent, follow Java. Deviations from Java need a justification in the PR.

### Dependencies

- Large/integration libraries must be **optional extras** in `pyproject.toml`, not core `dependencies`.

### Documentation

- Any external URL mentioned in the docs should have `<!-- markdown-link-check-disable-next-line -->` on the previous line.

## Testing

- Bias towards adding tests to existing files, rather than creating new files.
- Use existing test fixtures when possible.
- We have a strong bias towards integration testing over mocks. Mocks should be avoided whenever possible and should only be used if similar, existing tests are using mocks.
- Prefer a `for` loop over `@pytest.mark.parametrize` for many simple cases; each parametrized case adds per-test overhead. Use `parametrize` when cases need different fixtures, and separate tests when cases are complex.

### Required CI and Merge Queue

- Keep the `required_status_checks` list in the `Merge Queue` ruleset in `.asf.yaml` synchronized whenever a required job/check is added, renamed, or removed. Each entry is a job/check context name, not a workflow filename.
- Verify that every required context reports for both `pull_request` and `merge_group`. Its producer workflow must run on both events.
- When a workflow uses an aggregate required job, such as `python-ci-required`, keep `if: always()` and its `needs` list in sync with every job whose result should block merging.
- Do not use `pull_request` path filters in workflows that produce required contexts. A skipped workflow does not report its required context, which blocks pull requests and causes Merge Queue entries to time out.

## Commands

- **Install / set up dev env:** `make install` (installs `uv`, syncs all extras, builds Cython, installs pre-commit hooks)
- **Run unit tests:** `make test`
- **Run a subset:** `make test PYTEST_ARGS="-v -k <pattern>"`
- **Integration tests (Spark/Docker):** `make test-integration` (rebuild with `make test-integration-rebuild`)
- **Cloud storage suites:** `make test-s3` / `make test-adls` / `make test-gcs`
- **Lint & format:** `make lint`
- **Type check:** `make typecheck`
- **Docs preview / build:** `make docs-serve` / `make docs-build`
- **Clean build artifacts:** `make clean`
- **Use a specific Python:** prefix with `PYTHON=3.12`, e.g. `PYTHON=3.12 make install`

## PR & Commit Conventions

- Ensure that there are no existing PRs for this feature before beginning development.
- One concern per PR. Keep unrelated formatting/import churn out of feature PRs.
- Keep the first version of a PR minimal; defer optimizations and edge cases to follow-ups.
- Commit messages explain the *what* and *why*, not line-by-line implementation. Be as succinct as possible.
- The Apache License header is required on every new source file (enforced by `./dev/check-license`).
- Run `make lint`, `make typecheck`, and `make test` before pushing; CI runs all three plus the lockfile check.

### Backporting

See [`mkdocs/docs/how-to-release.md`](mkdocs/docs/how-to-release.md#patch-release) for the full release process.

- Land every change on `main` first. Backports are cherry-picks of commits already on `main`, never changes made only on a release branch.
- Backport only critical bug fixes and security patches, and only ones that stay backward compatible. New features and enhancements wait for the next major/minor release from `main`.
- Patch releases (e.g. `0.8.1`) are cut from a `pyiceberg-X.Y.x` branch created from the latest `pyiceberg-X.Y.0` release tag.
- Backport only for a planned patch release: the highest open `PyIceberg X.Y.Z` milestone with `Z > 0` whose `pyiceberg-X.Y.Z` tag does not exist yet. Older patch milestones don't count. Mark a backport for that release by setting its milestone on the issue, the fix PR, or the backport PR.

## GitHub Write Approval

- **Never** modify GitHub state without explicit user approval for that specific action in the current session; treat GitHub as read-only by default.
- **Ask first** before any GitHub write: show the exact target and action, including the full proposed content when applicable, then wait for explicit approval. This includes creating, editing, or deleting issues, pull requests, comments, reviews, labels, and branches, as well as merges, releases, and workflow runs.
- **Never** treat a request to investigate, implement, fix, draft, or prepare as approval to write to GitHub, or infer, reuse, or bypass approval.

## Boundaries

- **Never** add a hard (non-optional) dependency without discussion — keep heavy/integration libraries as optional extras.
- **Never** edit `uv.lock` by hand — regenerate it with `uv lock`.
- **Never** reach for a storage SDK (`boto3`, `s3fs`, `gcsfs`, `adlfs`) outside its `FileIO` backend module.
- **Never** break the public API or remove a public method without a `@deprecated` cycle.
- **Never** leak catalog- or engine-specific assumptions into the spec core (`schema.py`, `types.py`, `table/metadata.py`).
- **Never** commit secrets, credentials, or cloud tokens (integration tests can delete catalog data — never point them at production).
- **Ask first** before adding any third-party dependency or promoting internal (`_`-prefixed) APIs to public.
