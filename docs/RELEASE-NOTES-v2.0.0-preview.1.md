# Cirreum.Persistence.Sql 2.0.0-preview.1 — SQL persistence on .NET 11

The first preview of Cirreum.Persistence.Sql 2.0.0, the package's move to .NET 11.

## What's in this preview

**Targets `net11.0`.** `net10.0` applications stay on 1.x, which continues to be serviced.

**A cancelled call always throws.** Some methods threw `OperationCanceledException` and others returned it as
a failed result, so a cancelled request could be recorded as a failure. A timeout that is not the caller's
own is still a failed result.

**Foreign key errors from `ToResult` are always a conflict.** The generic overload returned a bad request.

**A null scalar fails for every type.** `GetScalarAsync<int>` returned `0`, so a `SUM` over no rows could not be
told from a real zero. Use `COALESCE` to ask for zero.

**On the `Cirreum.Result` 3.0.0 preview.** Everything in 1.0.16 is included.

## Compatibility

Breaking: see [MIGRATION-v2.md](MIGRATION-v2.md). The compiler does not find the three behavior changes. This
is a prerelease; the 2.0.0 surface may still change before GA.

## See also

- [MIGRATION-v2.md](MIGRATION-v2.md)
- [CHANGELOG.md](CHANGELOG.md) — `[Unreleased]` collects every 2.0.0 change across the previews.
