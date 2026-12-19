namespace Cirreum.Persistence.Internal;

using System.Data;

/// <summary>
/// Reads one row and tells a missing row from a stored default value.
/// </summary>
/// <remarks>
/// <c>QuerySingleOrDefaultAsync&lt;int&gt;</c> returns <c>0</c> both for a stored zero and for no row. For a type
/// that cannot be <see langword="null"/>, the rows are read as a sequence and counted.
/// </remarks>
internal static class RowReader {

	public static async Task<Optional<T>> ReadSingleAsync<T>(
		this ISqlConnection connection,
		string sql,
		object? parameters,
		IDbTransaction? transaction,
		CancellationToken cancellationToken) {

		if (default(T) is null) {
			return Optional.From(await connection
				.QuerySingleOrDefaultAsync<T>(sql, parameters, transaction, cancellationToken)
				.ConfigureAwait(false));
		}

		var rows = await connection
			.QueryAsync<T>(sql, parameters, transaction, cancellationToken)
			.ConfigureAwait(false);
		return FirstOrNone(rows, single: true);
	}

	public static async Task<Optional<T>> ReadFirstAsync<T>(
		this ISqlConnection connection,
		string sql,
		object? parameters,
		IDbTransaction? transaction,
		CancellationToken cancellationToken) {

		if (default(T) is null) {
			return Optional.From(await connection
				.QueryFirstOrDefaultAsync<T>(sql, parameters, transaction, cancellationToken)
				.ConfigureAwait(false));
		}

		var rows = await connection
			.QueryAsync<T>(sql, parameters, transaction, cancellationToken)
			.ConfigureAwait(false);
		return FirstOrNone(rows, single: false);
	}

	private static Optional<T> FirstOrNone<T>(IEnumerable<T> rows, bool single) {
		using var row = rows.GetEnumerator();
		if (!row.MoveNext()) {
			return default;
		}

		var first = row.Current;
		if (single && row.MoveNext()) {
			// The message LINQ and the database drivers' mappers use for the same failure.
			throw new InvalidOperationException("Sequence contains more than one element");
		}

		return Optional.From<T>(first);
	}

}
