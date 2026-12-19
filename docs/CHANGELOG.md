# Cirreum.Persistence.Sql Changelog

All notable changes to **Cirreum.Persistence.Sql** are documented in this file.

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) — [SemVer](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Breaking

- Targets `net11.0` only. `net10.0` applications stay on 1.x. See [MIGRATION-v2.md](MIGRATION-v2.md).
- Cancelling the caller's token throws `OperationCanceledException` from every method. `GetPagedAsync`, the
  `Multiple*` methods, `ExecuteAsync` and `ExecuteTransactionAsync` returned it as a failed result.
- `ToResult<T>()` returns `ConflictException` for a foreign key error, as `ToResult()` does.
- `GetScalarAsync<T>` fails when the scalar is `NULL` and `T` is a value type. It returned the default value.

### Changed

- `Cirreum.Result` is on 3.0.0. `Result`, `Result<T>` and `Optional<T>` are union types there, and
  `Optional<T>.Empty` is `None`.

## [1.0.16] - 2026-12-19

### Fixed

- A missing row is reported as missing when the result is a value type such as `int` or `Guid`. `GetAsync`,
  `UpdateAndGetAsync`, `DeleteAndGetAsync` and `InsertAndGetAsync` returned success with the type's default
  value, and the optional methods returned a value. Code that checked for `0` or `Guid.Empty` should check
  the result instead. `QueryOptionalAsync` now reads every row the SQL returns for a value type, so limit
  the SQL to one row.
- `GetPagedAsync` adds its paging clause when "limit" or "offset" appears only in a name, a string, a comment
  or a subquery. A column such as `CreditLimit` made it return every row.
- `GetPagedAsync` accepts SQL that ends in a semicolon, returns no rows for a page far past the end, and
  fails before running the query when the page or page size is below 1.
- `QuerySliceAsync` and `QueryCursorAsync` return a failure for a negative page size.
- `ExecuteTransactionAsync` returns the original failure when the rollback fails too, for example after a
  deadlock.
- Deleting a record in use is a `ConflictException` on SQLite with `ON DELETE RESTRICT`, and on MySQL.
- Results for constraint violations keep the database exception as the inner exception.

### Security

- `ToResult()` and `ToResult<T>()` no longer put the database's message in the result. It could reach a
  client and name the table, the constraint and the duplicate value.

### Updated

- `Cirreum.Exceptions` 1.2.0.

## [1.0.15] - 2026-12-14

### Fixed

- The package no longer requires the ASP.NET Core shared framework. It declared a reference to
  `Microsoft.AspNetCore.App` and used nothing from it, which made every application that
  referenced it depend on the ASP.NET Core runtime.

## [1.0.14] - 2026-10-25

### Updated

- Updated NuGet packages.

