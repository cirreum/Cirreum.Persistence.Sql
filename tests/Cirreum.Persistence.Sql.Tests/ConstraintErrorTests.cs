namespace Cirreum.Persistence.Sql.Tests;

using Cirreum.Exceptions;
using Cirreum.Persistence;
using Dapper;
using Microsoft.Data.Sqlite;
using System.Data;

public sealed class ConstraintErrorTests {

	// The package recognizes a driver's exception by its type name.
	private sealed class MySqlException(int number) : Exception("raw MySQL text") {
		public int Number { get; } = number;
	}

	private static ISqlConnection Open() {
		var connection = new SqliteConnection("Data Source=:memory:;Foreign Keys=True");
		connection.Open();
		connection.Execute("""
			CREATE TABLE Users (Id INTEGER PRIMARY KEY);
			CREATE TABLE Orders (Id INTEGER PRIMARY KEY, UserId INTEGER REFERENCES Users(Id) ON DELETE RESTRICT);
			CREATE TABLE Locked (Id INTEGER PRIMARY KEY);
			CREATE TRIGGER LockedDelete BEFORE DELETE ON Locked BEGIN SELECT RAISE(ABORT, 'locked by policy'); END;
			INSERT INTO Users VALUES (1);
			INSERT INTO Orders VALUES (1, 1);
			INSERT INTO Locked VALUES (1);
			""");
		return new SqliteSqlConnection(connection);
	}

	private static async Task<SqliteException> CatchAsync(ISqlConnection conn, string sql) {
		try {
			await conn.ExecuteAsync(sql, null, null, CancellationToken.None);
		} catch (SqliteException ex) {
			return ex;
		}
		throw new InvalidOperationException("The statement did not fail.");
	}

	[Theory]
	[InlineData("INSERT INTO Users VALUES (1)", typeof(AlreadyExistsException), typeof(AlreadyExistsException))]
	[InlineData("INSERT INTO Orders VALUES (2, 99)", typeof(ConflictException), typeof(BadRequestException))]
	public async Task To_result_hides_the_database_text_and_keeps_the_exception(string sql, Type plain, Type generic) {
		await using var conn = Open();
		var ex = await CatchAsync(conn, sql);

		var result = ex.ToResult();
		var typed = ex.ToResult<string>();

		result.Error.Should().BeOfType(plain);
		typed.Error.Should().BeOfType(generic);
		foreach (var error in new[] { result.Error!, typed.Error! }) {
			error.Message.Should().NotContain("constraint").And.NotContain("Users");
			error.InnerException.Should().BeSameAs(ex);
		}
	}

	[Fact]
	public async Task Commands_keep_the_database_exception() {
		await using var conn = Open();

		var duplicate = await conn.InsertAsync("INSERT INTO Users VALUES (1)");
		var typedDuplicate = await conn.InsertAndReturnAsync("INSERT INTO Users VALUES (1)", null, () => 1);
		var unknown = await conn.InsertAsync("INSERT INTO Orders VALUES (2, 99)");
		var typedUnknown = await conn.InsertAndReturnAsync("INSERT INTO Orders VALUES (2, 99)", null, () => 1);

		duplicate.Error!.InnerException.Should().BeOfType<SqliteException>();
		typedDuplicate.Error!.InnerException.Should().BeOfType<SqliteException>();
		unknown.Error!.InnerException.Should().BeOfType<SqliteException>();
		typedUnknown.Error!.InnerException.Should().BeOfType<SqliteException>();
	}

	[Fact]
	public async Task Delete_of_a_row_in_use_is_a_conflict_with_on_delete_restrict() {
		await using var conn = Open();

		var result = await conn.DeleteAsync("DELETE FROM Users WHERE Id = 1", null, 1);
		var typed = await conn.DeleteAndReturnAsync("DELETE FROM Users WHERE Id = 1", null, 1, () => 1);

		result.Error.Should().BeOfType<ConflictException>().Which.InnerException.Should().BeOfType<SqliteException>();
		typed.Error.Should().BeOfType<ConflictException>().Which.InnerException.Should().BeOfType<SqliteException>();
	}

	[Fact]
	public async Task An_application_trigger_is_not_a_foreign_key_violation() {
		await using var conn = Open();

		var ex = await CatchAsync(conn, "DELETE FROM Locked");

		ex.IsForeignKeyViolation().Should().BeFalse();
	}

	[Theory]
	[InlineData(1451, true)]
	[InlineData(1452, true)]
	[InlineData(1217, true)]
	[InlineData(1216, true)]
	[InlineData(1062, false)]
	public void MySql_foreign_key_errors_are_recognized(int number, bool expected) =>
		new MySqlException(number).IsForeignKeyViolation().Should().Be(expected);

	[Fact]
	public async Task Failed_rollback_does_not_hide_the_original_error() {
		var transaction = Substitute.For<IDbTransaction>();
		transaction.When(t => t.Rollback()).Do(_ => throw new InvalidOperationException("The transaction has completed."));
		var conn = Substitute.For<ISqlConnection>();
		conn.BeginTransaction().Returns(transaction);
		var original = new TimeoutException("deadlock victim");

		var thrown = await conn.ExecuteTransactionAsync(_ => throw original);
		var typedThrown = await conn.ExecuteTransactionAsync<int>(_ => throw original);
		var failed = await conn.ExecuteTransactionAsync(_ => Task.FromResult(Result.Fail(original)));
		var typedFailed = await conn.ExecuteTransactionAsync(_ => Task.FromResult(Result<int>.Fail(original)));

		thrown.Error.Should().BeSameAs(original);
		typedThrown.Error.Should().BeSameAs(original);
		failed.Error.Should().BeSameAs(original);
		typedFailed.Error.Should().BeSameAs(original);
		transaction.Received(4).Dispose();
	}
}
