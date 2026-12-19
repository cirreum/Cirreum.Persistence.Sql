namespace Cirreum.Persistence.Sql.Tests;

using Cirreum.Persistence;
using Microsoft.Data.Sqlite;

public sealed class ScalarNullTests {

	private enum Level { None, High }

	private static ISqlConnection Open() {
		var connection = new SqliteConnection("Data Source=:memory:");
		connection.Open();
		return new SqliteSqlConnection(connection);
	}

	[Fact]
	public async Task Null_scalar_fails_whatever_the_type() {
		await using var conn = Open();

		foreach (var error in new[] {
			(await conn.GetScalarAsync<int>("SELECT NULL")).Error,
			(await conn.GetScalarAsync<int?>("SELECT NULL")).Error,
			(await conn.GetScalarAsync<string>("SELECT NULL")).Error,
			(await conn.GetScalarAsync<decimal>("SELECT SUM(1) WHERE 1 = 0")).Error }) {
			error.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("COALESCE");
		}
	}

	[Fact]
	public async Task Scalar_is_converted_to_its_type() {
		await using var conn = Open();

		(await conn.GetScalarAsync<int>("SELECT 0")).Value.Should().Be(0);
		(await conn.GetScalarAsync<int>("SELECT @Value", new { Value = 7 })).Value.Should().Be(7);
		(await conn.GetScalarAsync<int?>("SELECT 7")).Value.Should().Be(7);
		(await conn.GetScalarAsync<decimal>("SELECT 1.5")).Value.Should().Be(1.5m);
		(await conn.GetScalarAsync<bool>("SELECT 1")).Value.Should().BeTrue();
		(await conn.GetScalarAsync<Level>("SELECT 1")).Value.Should().Be(Level.High);
		(await conn.GetScalarAsync<string>("SELECT 'a'")).Value.Should().Be("a");
	}

	[Fact]
	public async Task Mapper_sees_null_for_a_nullable_type() {
		await using var conn = Open();

		var result = await conn.GetScalarAsync<int?, string>("SELECT NULL", value => value?.ToString() ?? "none");

		result.Value.Should().Be("none");
	}

	[Fact]
	public async Task Database_error_is_thrown_as_is() {
		await using var conn = Open();

		var act = () => conn.GetScalarAsync<int>("SELECT Missing FROM Nowhere");

		await act.Should().ThrowAsync<SqliteException>();
	}
}
