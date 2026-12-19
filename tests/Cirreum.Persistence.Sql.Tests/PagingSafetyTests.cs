namespace Cirreum.Persistence.Sql.Tests;

using Cirreum.Persistence;
using Dapper;
using Microsoft.Data.Sqlite;

public sealed class PagingSafetyTests {

	public sealed class Account {
		public long Id { get; set; }
		public double CreditLimit { get; set; }
	}

	private static ISqlConnection Open() {
		var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();
		connection.Execute("""
			CREATE TABLE Accounts (Id INTEGER PRIMARY KEY, CreditLimit REAL, "Limit" REAL);
			INSERT INTO Accounts VALUES (1, 10, 1), (2, 20, 1), (3, 30, 1), (4, 40, 1), (5, 50, 1);
			""");
		return new SqliteSqlConnection(connection);
	}

	[Theory]
	[InlineData("SELECT Id, CreditLimit FROM Accounts ORDER BY Id")]
	[InlineData("SELECT Id FROM Accounts ORDER BY Id;")]
	[InlineData("SELECT Id FROM Accounts ORDER BY Id ; \r\n")]
	[InlineData("SELECT Id FROM Accounts ORDER BY Id -- limit 10 at most")]
	[InlineData("SELECT Id FROM Accounts ORDER BY Id; -- newest first; limit 10")]
	[InlineData("SELECT Id FROM Accounts /* offset 5 */ ORDER BY Id")]
	[InlineData("SELECT Id, 'limit 1' AS Note FROM Accounts ORDER BY Id")]
	[InlineData("SELECT Id, \"Limit\" FROM Accounts WHERE \"Limit\" > 0 ORDER BY Id")]
	[InlineData("SELECT Id FROM Accounts WHERE Id IN (SELECT Id FROM Accounts ORDER BY Id LIMIT 4) ORDER BY Id")]
	public async Task Page_is_applied_when_the_sql_has_no_paging_clause(string query) {
		await using var conn = Open();

		var result = await conn.GetPagedAsync<Account>($"SELECT COUNT(*) FROM Accounts; {query}", 2, 2);

		result.IsSuccess.Should().BeTrue(result.Error?.Message);
		result.Value!.Items.Select(a => a.Id).Should().Equal(3, 4);
	}

	[Theory]
	[InlineData("SELECT Id FROM Accounts ORDER BY Id LIMIT @PageSize OFFSET @Offset")]
	[InlineData("SELECT Id FROM Accounts ORDER BY Id limit @PageSize\n\toffset @Offset;")]
	[InlineData("SELECT Id FROM Accounts ORDER BY Id LIMIT (@PageSize) OFFSET (@Offset)")]
	[InlineData("SELECT Id FROM Accounts ORDER BY Id LIMIT 2 OFFSET 2")]
	public async Task Paging_clause_in_the_sql_is_kept(string query) {
		await using var conn = Open();

		var result = await conn.GetPagedAsync<Account>($"SELECT COUNT(*) FROM Accounts; {query}", 2, 2);

		result.IsSuccess.Should().BeTrue(result.Error?.Message);
		result.Value!.Items.Select(a => a.Id).Should().Equal(3, 4);
	}

	[Theory]
	[InlineData("SELECT Id, CAST(At AS DATETIMEOFFSET) At FROM A ORDER BY Id;", true)]
	[InlineData("SELECT [Limit], [Offset] FROM A ORDER BY Id", true)]
	[InlineData("SELECT a.Limit FROM A a WHERE a.Limit > @Limit ORDER BY Id", true)]
	[InlineData("SELECT Id FROM A ORDER BY Id OFFSET @Offset ROWS FETCH NEXT @PageSize ROWS ONLY", false)]
	[InlineData("SELECT Id FROM A ORDER BY Id OFFSET 0 ROWS", false)]
	[InlineData("SELECT Id FROM A ORDER BY Id OFFSET (@Page - 1) * @PageSize ROWS", false)]
	public async Task Sql_server_clause_is_added_only_when_missing(string query, bool added) {
		await using var conn = new SqlServerRecordingConnection();
		var sql = $"SELECT COUNT(*) FROM A; {query}";

		await conn.GetPagedAsync<Account>(sql, 10, 1);

		if (added) {
			conn.Sql.Should().EndWith("OFFSET @Offset ROWS FETCH NEXT @PageSize ROWS ONLY").And.NotContain("Id;");
		} else {
			conn.Sql.Should().Be(sql);
		}
	}

	[Fact]
	public async Task Page_far_past_the_end_is_empty() {
		await using var conn = Open();

		var result = await conn.GetPagedAsync<Account>(
			"SELECT COUNT(*) FROM Accounts; SELECT Id FROM Accounts ORDER BY Id", 100, 30_000_000);

		result.Value!.Items.Should().BeEmpty();
		result.Value.TotalCount.Should().Be(5);
	}

	[Theory]
	[InlineData(0, 1)]
	[InlineData(-5, 1)]
	[InlineData(10, 0)]
	[InlineData(10, -1)]
	public async Task Invalid_page_fails_before_the_query_runs(int pageSize, int page) {
		await using var conn = new SqlServerRecordingConnection();

		var result = await conn.GetPagedAsync<Account>("SELECT COUNT(*) FROM A; SELECT Id FROM A ORDER BY Id", pageSize, page);

		result.Error.Should().BeOfType<ArgumentOutOfRangeException>();
		conn.Sql.Should().BeEmpty();
	}

	[Theory]
	[InlineData(-1)]
	[InlineData(-2)]
	public async Task Negative_size_fails_for_slices_and_cursors(int pageSize) {
		await using var conn = Open();
		const string sql = "SELECT Id FROM Accounts ORDER BY Id LIMIT @PageSize";

		var slice = await conn.QuerySliceAsync<Account>(sql, pageSize);
		var mappedSlice = await conn.QuerySliceAsync<Account, long>(sql, pageSize, a => a.Id);
		var cursor = await conn.QueryCursorAsync<Account, long>(sql, pageSize, a => (a.Id, Guid.Empty));
		var mappedCursor = await conn.QueryCursorAsync<Account, long, long>(sql, pageSize, a => a.Id, id => (id, Guid.Empty));

		slice.Error.Should().BeOfType<ArgumentOutOfRangeException>();
		mappedSlice.Error.Should().BeOfType<ArgumentOutOfRangeException>();
		cursor.Error.Should().BeOfType<ArgumentOutOfRangeException>();
		mappedCursor.Error.Should().BeOfType<ArgumentOutOfRangeException>();
	}
}
