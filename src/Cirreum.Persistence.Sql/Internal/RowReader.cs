namespace Cirreum.Persistence.Internal;

using System.Data;
using System.Reflection;

/// <summary>
/// Reads one row or scalar and tells a missing value from a stored default value.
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

	/// <summary>
	/// Reads a scalar, which is empty when the database returned no row or <c>NULL</c>.
	/// </summary>
	public static async Task<Optional<T>> ReadScalarAsync<T>(
		this ISqlConnection connection,
		string sql,
		object? parameters,
		IDbTransaction? transaction,
		CancellationToken cancellationToken) {

		if (NullableScalar<T>.Read is { } read) {
			return await read(connection, sql, parameters, transaction, cancellationToken).ConfigureAwait(false);
		}

		return Optional.From(await connection
			.ExecuteScalarAsync<T>(sql, parameters, transaction, cancellationToken)
			.ConfigureAwait(false));
	}

	private static async Task<Optional<TValue>> ReadNullableScalarAsync<TValue>(
		ISqlConnection connection,
		string sql,
		object? parameters,
		IDbTransaction? transaction,
		CancellationToken cancellationToken) where TValue : struct {

		var value = await connection
			.ExecuteScalarAsync<TValue?>(sql, parameters, transaction, cancellationToken)
			.ConfigureAwait(false);
		return value.HasValue ? Optional.From<TValue>(value.Value) : default;
	}

	private delegate Task<Optional<T>> ScalarReader<T>(
		ISqlConnection connection,
		string sql,
		object? parameters,
		IDbTransaction? transaction,
		CancellationToken cancellationToken);

	// Asks the connection for T? when T is a value type. An unconstrained T cannot be written as a
	// nullable value type, so the call is built once for each type.
	private static class NullableScalar<T> {

		public static readonly ScalarReader<T>? Read = default(T) is null
			? null
			: typeof(RowReader)
				.GetMethod(nameof(ReadNullableScalarAsync), BindingFlags.NonPublic | BindingFlags.Static)!
				.MakeGenericMethod(typeof(T))
				.CreateDelegate<ScalarReader<T>>();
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
