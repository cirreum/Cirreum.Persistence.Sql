namespace Cirreum.Persistence.Sql.Tests;

using Cirreum.Persistence;
using Dapper;
using Microsoft.Data.Sqlite;

/// <summary>
/// A cancelled caller gets an <see cref="OperationCanceledException"/> from every method, and never a
/// failed result.
/// </summary>
public sealed class CancellationTests {

	private const string Batch = "SELECT COUNT(*) FROM Items; SELECT Id FROM Items ORDER BY Id";
	private static readonly CancellationToken Cancelled = new(canceled: true);

	private static (ISqlConnection Conn, SqliteConnection Raw) Open() {
		var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();
		connection.Execute("CREATE TABLE Items (Id INTEGER PRIMARY KEY); INSERT INTO Items VALUES (1);");
		return (new SqliteSqlConnection(connection), connection);
	}

	public static TheoryData<string, Func<ISqlConnection, CancellationToken, Task>> Calls => new() {
		{ "QueryAny", (c, ct) => c.QueryAnyAsync<long>("SELECT Id FROM Items", cancellationToken: ct) },
		{ "GetPaged", (c, ct) => c.GetPagedAsync<long>(Batch, 1, 1, cancellationToken: ct) },
		{ "GetPaged mapped", (c, ct) => c.GetPagedAsync<long, string>(Batch, 1, 1, i => $"{i}", cancellationToken: ct) },
		{ "MultipleGet", (c, ct) => c.MultipleGetAsync<string>(Batch, [1], _ => Task.FromResult<string?>("x"), cancellationToken: ct) },
		{ "MultipleGet 2", (c, ct) => c.MultipleGetAsync<int, int>(Batch, [1], _ => Task.FromResult<(int, int)?>((1, 2)), cancellationToken: ct) },
		{ "MultipleGet 3", (c, ct) => c.MultipleGetAsync<int, int, int>(Batch, [1], _ => Task.FromResult<(int, int, int)?>((1, 2, 3)), cancellationToken: ct) },
		{ "MultipleGetOptional", (c, ct) => c.MultipleGetOptionalAsync<string>(Batch, _ => Task.FromResult<string?>("x"), cancellationToken: ct) },
		{ "MultipleGetOptional 2", (c, ct) => c.MultipleGetOptionalAsync<int, int>(Batch, _ => Task.FromResult<(int, int)?>((1, 2)), cancellationToken: ct) },
		{ "MultipleGetOptional 3", (c, ct) => c.MultipleGetOptionalAsync<int, int, int>(Batch, _ => Task.FromResult<(int, int, int)?>((1, 2, 3)), cancellationToken: ct) },
		{ "MultipleQueryAny", (c, ct) => c.MultipleQueryAnyAsync<string>(Batch, _ => Task.FromResult<IReadOnlyList<string>?>(["x"]), cancellationToken: ct) },
		{ "Execute", (c, ct) => c.ExecuteAsync(async db => await db.InsertAsync("INSERT INTO Items VALUES (2)"), ct) },
		{ "Execute of T", (c, ct) => c.ExecuteAsync<long>(async db => await db.GetAsync<long>("SELECT Id FROM Items", 1), ct) },
		{ "Transaction", (c, ct) => c.ExecuteTransactionAsync(async db => await db.InsertAsync("INSERT INTO Items VALUES (2)"), ct) },
		{ "Transaction of T", (c, ct) => c.ExecuteTransactionAsync<long>(async db => await db.GetAsync<long>("SELECT Id FROM Items", 1), ct) },
	};

	[Theory]
	[MemberData(nameof(Calls))]
	public async Task Cancelled_call_throws(string name, Func<ISqlConnection, CancellationToken, Task> call) {
		var (conn, _) = Open();
		await using var __ = conn;

		var act = () => call(conn, Cancelled);

		await act.Should().ThrowAsync<OperationCanceledException>(name);
	}

	[Fact]
	public async Task Cancelled_while_reading_throws() {
		var (conn, _) = Open();
		await using var __ = conn;
		using var cts = new CancellationTokenSource();

		var act = () => conn.MultipleGetAsync<string>(Batch, [1], _ => {
			cts.Cancel();
			throw new OperationCanceledException(cts.Token);
		}, cancellationToken: cts.Token);

		await act.Should().ThrowAsync<OperationCanceledException>();
	}

	[Fact]
	public async Task Cancelled_transaction_is_rolled_back() {
		var (conn, raw) = Open();
		await using var _ = conn;
		using var cts = new CancellationTokenSource();

		var act = () => conn.ExecuteTransactionAsync(async db => {
			await db.InsertAsync("INSERT INTO Items VALUES (2)");
			cts.Cancel();
			return await db.InsertAsync("INSERT INTO Items VALUES (3)");
		}, cts.Token);

		await act.Should().ThrowAsync<OperationCanceledException>();
		raw.ExecuteScalar<int>("SELECT COUNT(*) FROM Items").Should().Be(1);
	}

	[Fact]
	public async Task A_timeout_that_is_not_the_callers_is_a_failed_result() {
		var (conn, _) = Open();
		await using var __ = conn;

		var result = await conn.ExecuteTransactionAsync(_ => throw new TaskCanceledException("HTTP timeout"));

		result.Error.Should().BeOfType<TaskCanceledException>();
	}
}
