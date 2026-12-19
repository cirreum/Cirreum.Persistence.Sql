namespace Cirreum.Persistence;

using Cirreum;
using Cirreum.Exceptions;
using System.Reflection;

/// <summary>
/// Database-agnostic extension methods for detecting constraint violations.
/// Uses reflection to inspect exception properties without requiring references to specific database libraries.
/// </summary>
/// <remarks>
/// Supported databases:
/// <list type="bullet">
/// <item><description>SQL Server (Microsoft.Data.SqlClient) - Error numbers 2627, 2601 (unique), 547 (FK)</description></item>
/// <item><description>SQLite (Microsoft.Data.Sqlite) - Extended error codes 1555, 2067 (unique), 787 (FK)</description></item>
/// <item><description>PostgreSQL (Npgsql) - SQL states 23505 (unique), 23503 (FK)</description></item>
/// <item><description>MySQL (MySql.Data / MySqlConnector) - Error numbers 1062 (unique), 1452 (FK)</description></item>
/// </list>
/// </remarks>
public static class SqlExceptionExtensions {

	private const string UniqueConstraintMessage = "Record already exists";
	private const string ForeignKeyMessage = "The operation conflicts with a related record";

	#region Unique Constraint Detection

	/// <summary>
	/// Determines whether the exception represents a unique constraint or unique index violation.
	/// </summary>
	/// <param name="ex">The exception to inspect.</param>
	/// <returns>True if the exception indicates a duplicate key violation; otherwise, false.</returns>
	public static bool IsUniqueConstraintViolation(this Exception ex) {
		var typeName = ex.GetType().Name;

		return typeName switch {
			// SQL Server: error numbers 2627 (PK violation), 2601 (unique index violation)
			"SqlException" => GetInt32Property(ex, "Number") is 2627 or 2601,

			// SQLite: extended error codes 1555 (SQLITE_CONSTRAINT_PRIMARYKEY), 2067 (SQLITE_CONSTRAINT_UNIQUE)
			"SqliteException" => GetInt32Property(ex, "SqliteExtendedErrorCode") is 1555 or 2067,

			// PostgreSQL: SQL state 23505 (unique_violation)
			"PostgresException" => GetStringProperty(ex, "SqlState") == "23505",

			// MySQL: error number 1062 (ER_DUP_ENTRY)
			"MySqlException" => GetInt32Property(ex, "Number") == 1062,

			_ => false
		};
	}

	/// <summary>
	/// Determines whether the exception represents a foreign key constraint violation.
	/// </summary>
	/// <param name="ex">The exception to inspect.</param>
	/// <returns>True if the exception indicates a foreign key violation; otherwise, false.</returns>
	public static bool IsForeignKeyViolation(this Exception ex) {
		var typeName = ex.GetType().Name;

		return typeName switch {
			// SQL Server: error number 547 (FK violation)
			"SqlException" => GetInt32Property(ex, "Number") == 547,

			// SQLite: extended error code 787 (SQLITE_CONSTRAINT_FOREIGNKEY). ON DELETE RESTRICT raises 1811
			// (SQLITE_CONSTRAINT_TRIGGER) instead, which an application's own triggers raise too.
			"SqliteException" => GetInt32Property(ex, "SqliteExtendedErrorCode") switch {
				787 => true,
				1811 => ex.Message.Contains("FOREIGN KEY constraint failed", StringComparison.Ordinal),
				_ => false
			},

			// PostgreSQL: SQL state 23503 (foreign_key_violation)
			"PostgresException" => GetStringProperty(ex, "SqlState") == "23503",

			// MySQL: 1216 and 1452 (no referenced row), 1217 and 1451 (row is referenced)
			"MySqlException" => GetInt32Property(ex, "Number") is 1216 or 1217 or 1451 or 1452,

			_ => false
		};
	}

	/// <summary>
	/// Determines whether the exception represents any constraint violation (unique, FK, etc).
	/// </summary>
	/// <param name="ex">The exception to inspect.</param>
	/// <returns>True if the exception indicates any constraint violation; otherwise, false.</returns>
	public static bool IsConstraintViolation(this Exception ex) =>
		ex.IsUniqueConstraintViolation() || ex.IsForeignKeyViolation();

	#endregion

	#region Result Conversion

	/// <summary>
	/// Attempts to convert a database exception to an appropriate <see cref="Result"/> based on the error type.
	/// </summary>
	/// <param name="ex">The exception to convert.</param>
	/// <param name="uniqueConstraintMessage">The message to use for unique constraint violations.</param>
	/// <param name="foreignKeyMessage">The message to use for foreign key violations, or null to not handle FK violations.</param>
	/// <param name="result">The resulting <see cref="Result"/> if a known constraint violation was detected.</param>
	/// <returns>True if the exception was a recognized constraint violation and was converted; otherwise, false.</returns>
	public static bool TryToResult(
		this Exception ex,
		string uniqueConstraintMessage,
		string? foreignKeyMessage,
		out Result result) {

		if (ex.IsUniqueConstraintViolation()) {
			result = Result.Fail(new AlreadyExistsException(uniqueConstraintMessage, ex));
			return true;
		}

		if (foreignKeyMessage is not null && ex.IsForeignKeyViolation()) {
			result = Result.Fail(new BadRequestException(foreignKeyMessage, ex));
			return true;
		}

		result = default;
		return false;
	}

	/// <summary>
	/// Attempts to convert a database exception to an appropriate <see cref="Result{T}"/> based on the error type.
	/// </summary>
	/// <typeparam name="T">The type of the value that would have been returned on success.</typeparam>
	/// <param name="ex">The exception to convert.</param>
	/// <param name="uniqueConstraintMessage">The message to use for unique constraint violations.</param>
	/// <param name="foreignKeyMessage">The message to use for foreign key violations, or null to not handle FK violations.</param>
	/// <param name="result">The resulting <see cref="Result{T}"/> if a known constraint violation was detected.</param>
	/// <returns>True if the exception was a recognized constraint violation and was converted; otherwise, false.</returns>
	public static bool TryToResult<T>(
		this Exception ex,
		string uniqueConstraintMessage,
		string? foreignKeyMessage,
		out Result<T> result) {

		if (ex.IsUniqueConstraintViolation()) {
			result = Result<T>.Fail(new AlreadyExistsException(uniqueConstraintMessage, ex));
			return true;
		}

		if (foreignKeyMessage is not null && ex.IsForeignKeyViolation()) {
			result = Result<T>.Fail(new BadRequestException(foreignKeyMessage, ex));
			return true;
		}

		result = default;
		return false;
	}

	/// <summary>
	/// Attempts to convert a foreign key violation to a <see cref="ConflictException"/> result.
	/// Used for DELETE operations where FK violations mean the record is still in use.
	/// </summary>
	/// <param name="ex">The exception to convert.</param>
	/// <param name="foreignKeyMessage">The message to use for foreign key violations.</param>
	/// <param name="result">The resulting <see cref="Result"/> if a foreign key violation was detected.</param>
	/// <returns>True if the exception was a foreign key violation and was converted; otherwise, false.</returns>
	public static bool TryToDeleteResult(
		this Exception ex,
		string foreignKeyMessage,
		out Result result) {

		if (ex.IsForeignKeyViolation()) {
			result = Result.Fail(new ConflictException(foreignKeyMessage, ex));
			return true;
		}

		result = default;
		return false;
	}

	/// <summary>
	/// Tries to convert an exception to a failed <see cref="Result{T}"/> for DELETE operations.
	/// Used for DELETE operations where FK violations mean the record is still in use.
	/// </summary>
	/// <typeparam name="T">The type of the result value.</typeparam>
	/// <param name="ex">The exception to convert.</param>
	/// <param name="foreignKeyMessage">The message to use for foreign key violations.</param>
	/// <param name="result">The resulting <see cref="Result{T}"/> if a foreign key violation was detected.</param>
	/// <returns>True if the exception was a foreign key violation and was converted; otherwise, false.</returns>
	public static bool TryToDeleteResult<T>(
		this Exception ex,
		string foreignKeyMessage,
		out Result<T> result) {

		if (ex.IsForeignKeyViolation()) {
			result = Result<T>.Fail(new ConflictException(foreignKeyMessage, ex));
			return true;
		}

		result = default;
		return false;
	}

	/// <summary>
	/// Converts a database exception to an appropriate <see cref="Result"/> based on the error type.
	/// For a constraint violation the message is general, because it can reach a client, and the database
	/// exception is the inner exception.
	/// </summary>
	/// <param name="ex">The exception to convert.</param>
	/// <returns>
	/// A failed <see cref="Result"/> with an appropriate exception type:
	/// <see cref="AlreadyExistsException"/> for unique constraint violations,
	/// <see cref="ConflictException"/> for foreign key violations,
	/// or the original exception for all other cases.
	/// </returns>
	public static Result ToResult(this Exception ex) {
		if (ex.IsUniqueConstraintViolation()) {
			return Result.Fail(new AlreadyExistsException(UniqueConstraintMessage, ex));
		}
		if (ex.IsForeignKeyViolation()) {
			return Result.Fail(new ConflictException(ForeignKeyMessage, ex));
		}
		return Result.Fail(ex);
	}

	/// <summary>
	/// Converts a database exception to an appropriate <see cref="Result{T}"/> based on the error type.
	/// For a constraint violation the message is general, because it can reach a client, and the database
	/// exception is the inner exception.
	/// </summary>
	/// <typeparam name="T">The type of the value that would have been returned on success.</typeparam>
	/// <param name="ex">The exception to convert.</param>
	/// <returns>
	/// A failed <see cref="Result{T}"/> with an appropriate exception type:
	/// <see cref="AlreadyExistsException"/> for unique constraint violations,
	/// <see cref="BadRequestException"/> for foreign key violations,
	/// or the original exception for all other cases.
	/// </returns>
	public static Result<T> ToResult<T>(this Exception ex) {
		if (ex.IsUniqueConstraintViolation()) {
			return Result<T>.Fail(new AlreadyExistsException(UniqueConstraintMessage, ex));
		}
		if (ex.IsForeignKeyViolation()) {
			return Result<T>.Fail(new BadRequestException(ForeignKeyMessage, ex));
		}
		return Result.Fail<T>(ex);
	}

	#endregion

	#region Reflection Helpers

	private static int? GetInt32Property(Exception ex, string propertyName) {
		var property = ex.GetType().GetProperty(propertyName, BindingFlags.Public | BindingFlags.Instance);
		return property?.GetValue(ex) as int?;
	}

	private static string? GetStringProperty(Exception ex, string propertyName) {
		var property = ex.GetType().GetProperty(propertyName, BindingFlags.Public | BindingFlags.Instance);
		return property?.GetValue(ex) as string;
	}

	#endregion

}
