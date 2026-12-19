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

### `ToResult` puts the database's error text in the result

- **SemVer:** Patch
- **Trigger:** the next Persistence.Sql release, once `Cirreum.Exceptions` has constructors that take
  an inner exception. Fix on .NET 10 and carry to the .NET 11 branch.
- **Noted:** 2026-12-19

`ToResult()` and `ToResult<T>()` use the database's message for a constraint violation. A server sends
that message to the client as `Detail`, and it can name the table, the constraint and the duplicate
value. The original exception is also dropped, so logs lose it. The package's own calls are on reads,
where a constraint violation is unlikely; an application calling either method on a write is exposed.

- Use a general message and keep the original exception as the inner exception.
- The two overloads disagree on a foreign key violation: `ConflictException` from one and
  `BadRequestException` from the other. Both are documented, so pick one at the next major.
