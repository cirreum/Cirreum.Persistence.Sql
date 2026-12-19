# Cirreum.Persistence.Sql v1 → v2 Migration

## Why v2

v2 is the package's move to .NET 11. It also makes three outcomes the same in every method: a cancelled
call, a foreign key error, and a scalar that is null.

## Breaking Changes — Find/Replace Table

| Removed or changed | Replace with |
|---|---|
| `net10.0` | `net11.0`. A `net10.0` application stays on 1.x. |
| A cancelled call returned as a failed result | The call throws `OperationCanceledException`. Affects `GetPagedAsync`, the `Multiple*` methods, `ExecuteAsync` and `ExecuteTransactionAsync`. |
| `BadRequestException` from `ex.ToResult<T>()` for a foreign key error | `ConflictException`, as `ex.ToResult()` returns. |
| `GetScalarAsync<int>` returning `0` for `NULL` | A failed result. Use `COALESCE(…, 0)` in the SQL to get `0`. |
| `Optional<T>.Empty` and `IsEmpty` | `None` and `IsNone`, from `Cirreum.Result` 3.0. |

## New Capabilities

- **Results in a `switch`.** `Result`, `Result<T>` and `Optional<T>` are union types in `Cirreum.Result`
  3.0. See that package's migration guide.

## Migration Walkthrough

1. **Target `net11.0`** and use the .NET 11 SDK.
2. **Build.** The compiler finds the renamed `Optional<T>` members. It does not find the other three
   changes, so look for them in the next steps.
3. **Search for `GetScalarAsync` with `SUM`, `MAX`, `MIN`, `AVG` or a nullable column.** These return `NULL`
   when no row matches. Add `COALESCE`, or read a nullable type with the overload that takes a mapper.
   `COUNT` never returns `NULL`.
4. **Search for code that looks for `OperationCanceledException` in a result's error.** Let it throw.
   In an operation handler there is usually nothing to do.
5. **Search for `ToResult<`** on an exception, and for a check of `BadRequestException` after a write
   inside `ExecuteAsync` or `ExecuteTransactionAsync`.

## What Didn't Change

- `ISqlConnection`, `ISqlConnectionFactory` and `IMultipleResult`.
- Insert and update commands, such as `InsertAsync`, still return `BadRequestException` for a foreign key
  error, and delete commands still return `ConflictException`.
- A timeout from something the operation calls, such as an HTTP request, is still a failed result. Only
  cancelling the token passed to the method throws.
- A cancelled transaction is still rolled back.

## Downstream Package Impact

`Cirreum.Persistence.SQLite` and `Cirreum.Persistence.SqlServer` move to `net11.0` with their own majors.
Their source needs no change for this package.
