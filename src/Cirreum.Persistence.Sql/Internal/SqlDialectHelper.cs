namespace Cirreum.Persistence.Internal;

using System.Text.RegularExpressions;

/// <summary>
/// Provides database-agnostic helpers for SQL dialect differences.
/// Uses reflection to inspect connection types without requiring references to specific database libraries.
/// </summary>
/// <remarks>
/// Supported databases:
/// <list type="bullet">
/// <item><description>SQL Server (Microsoft.Data.SqlClient) - OFFSET @Offset ROWS FETCH NEXT @PageSize ROWS ONLY</description></item>
/// <item><description>SQLite (Microsoft.Data.Sqlite) - LIMIT @PageSize OFFSET @Offset</description></item>
/// <item><description>PostgreSQL (Npgsql) - LIMIT @PageSize OFFSET @Offset</description></item>
/// <item><description>MySQL (MySql.Data / MySqlConnector) - LIMIT @PageSize OFFSET @Offset</description></item>
/// </list>
/// </remarks>
internal static partial class SqlDialectHelper {

	/// <summary>
	/// Appends the appropriate OFFSET/LIMIT clause for pagination if not already present.
	/// The syntax is determined by inspecting the connection type name.
	/// </summary>
	/// <param name="sql">The SQL query to append pagination to.</param>
	/// <param name="connection">The connection to determine the database provider from.</param>
	/// <returns>The SQL with pagination clause appended, or the original SQL if already present.</returns>
	public static string AppendOffsetIfNeeded(string sql, ISqlConnection connection) {
		var code = MaskNonCode(sql);
		if (PagingClause().IsMatch(code)) {
			return sql;
		}

		// The clause belongs to the last statement, so the semicolon that ends it is removed. The clause
		// starts a new line because the SQL may end in a comment.
		var statement = sql.ToCharArray();
		for (var i = code.Length - 1; i >= 0 && (code[i] == ';' || char.IsWhiteSpace(code[i])); i--) {
			if (code[i] == ';') {
				statement[i] = ' ';
			}
		}

		return $"{new string(statement).TrimEnd()}\n{GetOffsetClause(connection)}";
	}

	/// <summary>
	/// Returns the SQL with comments, quoted text and everything inside parentheses blanked out, so that a
	/// search finds only the keywords of the outer statements. Every character keeps its position.
	/// </summary>
	private static string MaskNonCode(string sql) {
		var masked = sql.ToCharArray();
		var depth = 0;
		var i = 0;

		while (i < sql.Length) {
			var start = i;
			var current = sql[i];
			var next = i + 1 < sql.Length ? sql[i + 1] : '\0';

			if (current == '-' && next == '-') {
				i = EndOf(sql, "\n", i);
				Blank(masked, start, i, ' ');
			} else if (current == '/' && next == '*') {
				i = EndOf(sql, "*/", i + 2);
				Blank(masked, start, i, ' ');
			} else if (current is '\'' or '"' or '`' or '[') {
				i = EndOf(sql, current == '[' ? "]" : current.ToString(), i + 1);
				Blank(masked, start, i, depth > 0 ? ' ' : '"');
			} else {
				if (current == ')' && depth > 0) {
					depth--;
				}
				if (depth > 0) {
					masked[i] = ' ';
				}
				if (current == '(') {
					depth++;
				}
				i++;
			}
		}

		return new string(masked);
	}

	private static int EndOf(string sql, string terminator, int from) {
		var index = from < sql.Length ? sql.IndexOf(terminator, from, StringComparison.Ordinal) : -1;
		return index < 0 ? sql.Length : index + terminator.Length;
	}

	private static void Blank(char[] text, int start, int end, char replacement) =>
		Array.Fill(text, replacement, start, end - start);
	// OFFSET or LIMIT as a keyword: a whole word, not a parameter or a qualified column, with an operand.
	[GeneratedRegex(@"(?<![\w@$:.])(?:OFFSET|LIMIT)(?:\s*[@:$?(\d]|\s+ALL\b)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
	private static partial Regex PagingClause();

	/// <summary>
	/// Gets the appropriate OFFSET clause for the given connection's database provider.
	/// </summary>
	private static string GetOffsetClause(ISqlConnection connection) {
		var typeName = connection.GetType().Name;

		// SQL Server uses OFFSET/FETCH syntax
		if (typeName.Contains("SqlServerConnection", StringComparison.OrdinalIgnoreCase) ||
			typeName.Contains("SqlServer", StringComparison.OrdinalIgnoreCase) ||
			typeName.Contains("SqlConnection", StringComparison.OrdinalIgnoreCase) &&
			!typeName.Contains("Sqlite", StringComparison.OrdinalIgnoreCase)) {
			return "OFFSET @Offset ROWS FETCH NEXT @PageSize ROWS ONLY";
		}

		// SQLite, PostgreSQL, MySQL all use LIMIT/OFFSET syntax
		// This is the more common syntax across databases
		return "LIMIT @PageSize OFFSET @Offset";
	}

}
