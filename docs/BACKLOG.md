# Backlog

Deferred work for **Cirreum.Persistence.Sql**. Items here are tracked but not yet ready
to ship — either because the cost outweighs the benefit in isolation, or
because they're waiting on a forcing function (a related change, a consumer
upgrade, a coordinated multi-repo rollout).

## How this file works

- Each item is a `###` heading so it can be linked to and parsed.
- Each item declares **`SemVer:`** (`Patch` | `Minor` | `Major` | `Unspecified`),
  **`Trigger:`** (the human-readable condition that will make it ready), and
  **`Noted:`** (the date the item was added). Write them one per line, with or
  without a leading `- ` bullet — both parse:

  ```markdown
  ### A short imperative title

  **SemVer:** Patch
  **Trigger:** What will make this ready.
  **Noted:** 2026-01-01

  What the work is and why it was deferred.
  ```
- The Cirreum DevOps release scripts (`PatchRelease`, `MinorRelease`,
  `MajorRelease`) surface items at-or-below the requested bump level so the
  operator can decide whether to fold them in before tagging.
- Items that ship: move from this file to `docs/CHANGELOG.md` under
  `[Unreleased]`. Items that grow into design discussions: promote to an ADR.

- **File cross-repo work in the repo where it *starts*** — the lowest layer in the
  chain — not only where the symptom is felt. Releases climb bottom-up, so an item
  filed only at the top surfaces after every rung it depends on has already shipped.

## Queued

### Behavior changes for 2.0

- **SemVer:** Major
- **Trigger:** the .NET 11 branch, before 2.0.0 GA.
- **Noted:** 2026-12-19

- **Foreign key errors.** `ToResult()` returns `ConflictException` and `ToResult<T>()` returns
  `BadRequestException`. Use `ConflictException` for both.
- **Cancellation.** `QueryAnyAsync` and most reads throw `OperationCanceledException`; `GetPagedAsync`, the
  `Multiple*` methods, `ExecuteAsync` and `ExecuteTransactionAsync` return it as a failed result. Always throw.
- **`GetScalarAsync<int>` on NULL** returns `0`, although the method has an error for a null scalar.

### SQL Server `CHECK` violations are reported as foreign key errors

- **SemVer:** Minor
- **Trigger:** a way to tell them apart that does not depend on the server's language.
- **Noted:** 2026-12-19

SQL Server uses error 547 for both, so a failed `CHECK` becomes "Referenced record does not exist". Known
from the error's definition, not reproduced.

### `MultipleGetAsync<int>` cannot see a missing row

- **SemVer:** Minor
- **Trigger:** the next change to `IMultipleResult`, which the SQLite and SQL Server packages implement.
- **Noted:** 2026-12-19

`ReadSingleOrDefaultAsync<int>` returns `0` for no row. 1.0.16 fixed this for the single-query methods; here
the application's own function does the reading. Reading `int?` works today.

### Paged, slice and cursor queries drop Dapper's `DynamicParameters`

- **SemVer:** Minor
- **Trigger:** an application that needs it.
- **Noted:** 2026-12-19

`ParameterHelper.ToDictionary` copies an object's properties, and a `DynamicParameters` keeps its values
elsewhere. The query fails with a missing-parameter error. A dictionary works.
