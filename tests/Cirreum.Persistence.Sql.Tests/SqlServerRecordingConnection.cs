namespace Cirreum.Persistence.Sql.Tests;

using Cirreum.Persistence;
using System.Data;

/// <summary>
/// Records the SQL and parameters of a paged query. Its name makes the package use SQL Server syntax.
/// </summary>
internal sealed class SqlServerRecordingConnection : ISqlConnection {

	public string Sql { get; private set; } = "";

	public Task<IMultipleResult> QueryMultipleAsync(string sql, object? parameters,
		IDbTransaction? transaction, CancellationToken cancellationToken) {
		this.Sql = sql;
		return Task.FromResult(Substitute.For<IMultipleResult>());
	}

	public Task<T?> QuerySingleOrDefaultAsync<T>(string sql, object? parameters,
		IDbTransaction? transaction, CancellationToken cancellationToken) => throw new NotSupportedException();

	public Task<T?> QueryFirstOrDefaultAsync<T>(string sql, object? parameters,
		IDbTransaction? transaction, CancellationToken cancellationToken) => throw new NotSupportedException();

	public Task<IEnumerable<T>> QueryAsync<T>(string sql, object? parameters,
		IDbTransaction? transaction, CancellationToken cancellationToken) => throw new NotSupportedException();

	public Task<T?> ExecuteScalarAsync<T>(string sql, object? parameters,
		IDbTransaction? transaction, CancellationToken cancellationToken) => throw new NotSupportedException();

	public Task<int> ExecuteAsync(string sql, object? parameters,
		IDbTransaction? transaction, CancellationToken cancellationToken) => throw new NotSupportedException();

	public IDbTransaction BeginTransaction() => throw new NotSupportedException();

	public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
