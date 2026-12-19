namespace Cirreum.Persistence.Sql.Tests;

using Cirreum.Exceptions;
using Cirreum.Persistence;
using Dapper;
using Microsoft.Data.Sqlite;

/// <summary>
/// A missing row is reported as missing whatever type is read. A value type has no <see langword="null"/>,
/// so its default must not be taken for a row.
/// </summary>
public sealed class MissingRowTests {

	private static ISqlConnection Open() {
		var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();
		connection.Execute("""
			CREATE TABLE Items (Id INTEGER PRIMARY KEY, Quantity INTEGER NULL);
			INSERT INTO Items VALUES (1, 0), (2, 5), (3, NULL);
			""");
		return new SqliteSqlConnection(connection);
	}

	[Fact]
	public async Task Get_fails_when_the_row_is_missing() {
		await using var conn = Open();

		var result = await conn.GetAsync<long>("SELECT Quantity FROM Items WHERE Id = 99", 99);
		var mapped = await conn.GetAsync<long, string>("SELECT Quantity FROM Items WHERE Id = 99", 99, q => $"{q}");

		result.Error.Should().BeOfType<NotFoundException>();
		mapped.Error.Should().BeOfType<NotFoundException>();
	}

	[Fact]
	public async Task Get_returns_a_default_value_that_is_stored() {
		await using var conn = Open();

		var result = await conn.GetAsync<long>("SELECT Quantity FROM Items WHERE Id = 1", 1);

		result.IsSuccess.Should().BeTrue();
		result.Value.Should().Be(0);
	}

	[Fact]
	public async Task Optional_reads_are_empty_when_the_row_is_missing() {
		await using var conn = Open();
		const string sql = "SELECT Quantity FROM Items WHERE Id = 99";

		(await conn.GetOptionalAsync<long>(sql)).Value.HasValue.Should().BeFalse();
		(await conn.QueryOptionalAsync<long>(sql)).Value.HasValue.Should().BeFalse();
		(await conn.GetOptionalAsync<long, string>(sql, q => $"{q}")).Value.HasValue.Should().BeFalse();
		(await conn.QueryOptionalAsync<long, string>(sql, q => $"{q}")).Value.HasValue.Should().BeFalse();
	}

	[Fact]
	public async Task Optional_reads_have_a_default_value_that_is_stored() {
		await using var conn = Open();
		const string sql = "SELECT Quantity FROM Items WHERE Id = 1";

		(await conn.GetOptionalAsync<long>(sql)).Value.HasValue.Should().BeTrue();
		(await conn.QueryOptionalAsync<long>(sql)).Value.HasValue.Should().BeTrue();
	}

	[Fact]
	public async Task Nullable_value_type_reads_a_null_column_as_missing() {
		await using var conn = Open();

		(await conn.GetOptionalAsync<long?>("SELECT Quantity FROM Items WHERE Id = 3"))
			.Value.HasValue.Should().BeFalse();
	}

	[Fact]
	public async Task Query_optional_returns_the_first_of_several_rows() {
		await using var conn = Open();

		(await conn.QueryOptionalAsync<long>("SELECT Id FROM Items ORDER BY Id")).Value.Value.Should().Be(1);
	}

	[Fact]
	public async Task Get_optional_fails_when_there_is_more_than_one_row() {
		await using var conn = Open();

		var result = await conn.GetOptionalAsync<long>("SELECT Id FROM Items");

		result.Error.Should().BeOfType<InvalidOperationException>();
		result.Error!.Message.Should().Contain("more than one");
	}

	[Fact]
	public async Task Update_and_get_fails_when_the_row_is_missing() {
		await using var conn = Open();

		var missing = await conn.UpdateAndGetAsync<long>(
			"UPDATE Items SET Quantity = 1 WHERE Id = 99 RETURNING Id", null, 99);
		var found = await conn.UpdateAndGetAsync<long>(
			"UPDATE Items SET Quantity = 1 WHERE Id = 2 RETURNING Id", null, 2);

		missing.Error.Should().BeOfType<NotFoundException>();
		found.Value.Should().Be(2);
	}

	[Fact]
	public async Task Delete_and_get_fails_when_the_row_is_missing() {
		await using var conn = Open();

		var missing = await conn.DeleteAndGetAsync<long>("DELETE FROM Items WHERE Id = 99 RETURNING Id", null, 99);
		var found = await conn.DeleteAndGetAsync<long>("DELETE FROM Items WHERE Id = 2 RETURNING Id", null, 2);

		missing.Error.Should().BeOfType<NotFoundException>();
		found.Value.Should().Be(2);
	}

	[Fact]
	public async Task Insert_and_get_fails_when_no_row_comes_back() {
		await using var conn = Open();

		var result = await conn.InsertAndGetAsync<long>(
			"INSERT INTO Items SELECT 9, 9 WHERE 1 = 0 RETURNING Id");

		result.Error.Should().BeOfType<InvalidOperationException>();
	}

	[Fact]
	public async Task Optional_writes_pass_the_mapper_an_empty_value() {
		await using var conn = Open();

		var updated = await conn.UpdateAndGetOptionalAsync<long, bool>(
			"UPDATE Items SET Quantity = 1 WHERE Id = 99 RETURNING Id", null, id => id.HasValue);
		var deleted = await conn.DeleteAndGetOptionalAsync<long, bool>(
			"DELETE FROM Items WHERE Id = 99 RETURNING Id", null, id => id.HasValue);

		updated.Value.Should().BeFalse();
		deleted.Value.Should().BeFalse();
	}
}
