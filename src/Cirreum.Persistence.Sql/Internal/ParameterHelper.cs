namespace Cirreum.Persistence.Internal;

internal static class ParameterHelper {

	public static Dictionary<string, object?> MergeWithPageSize(object? parameters, int pageSize) {
		var merged = ToDictionary(parameters);

		if (merged.ContainsKey("PageSize")) {
			throw new ArgumentException(
				"Parameters must not include 'PageSize'; it is added automatically from the pageSize parameter.",
				nameof(parameters));
		}

		merged["PageSize"] = pageSize;
		return merged;
	}

	public static Dictionary<string, object?> MergeWithPaging(object? parameters, int pageSize, int page) {
		var merged = ToDictionary(parameters);

		// Only set PageSize if not already provided (allows passing request object with PageSize property)
		if (!merged.ContainsKey("PageSize")) {
			merged["PageSize"] = pageSize;
		}

		// Always calculate and set Offset from page/pageSize
		merged["Offset"] = CalculateOffset(pageSize, page);
		return merged;
	}

	public static (Dictionary<string, object?> Merged, int PageSize, int Page) MergeWithPaging(object parameters) {
		var merged = ToDictionary(parameters);

		if (!merged.TryGetValue("PageSize", out var pageSizeObj) || pageSizeObj is not int pageSize) {
			throw new ArgumentException(
				"Parameters must include a 'PageSize' property of type int.",
				nameof(parameters));
		}

		if (!merged.TryGetValue("Page", out var pageObj) || pageObj is not int page) {
			throw new ArgumentException(
				"Parameters must include a 'Page' property of type int.",
				nameof(parameters));
		}

		merged["Offset"] = CalculateOffset(pageSize, page);
		return (merged, pageSize, page);
	}

	/// <summary>
	/// Returns the error for a page that cannot exist, or <see langword="null"/> when both values are valid.
	/// </summary>
	public static ArgumentOutOfRangeException? ValidatePaging(int pageSize, int page) {
		if (pageSize < 1) {
			return new ArgumentOutOfRangeException(nameof(pageSize), pageSize, "Page size must be 1 or greater.");
		}
		if (page < 1) {
			return new ArgumentOutOfRangeException(nameof(page), page, "Page number must be 1 or greater.");
		}
		return null;
	}

	/// <summary>
	/// Returns the error for a negative slice or cursor size, or <see langword="null"/> when it is valid.
	/// </summary>
	public static ArgumentOutOfRangeException? ValidateSize(int pageSize) =>
		pageSize < 0
			? new ArgumentOutOfRangeException(nameof(pageSize), pageSize, "Page size cannot be negative.")
			: null;

	// The product of two ints can exceed an int. The offset stays an int where it fits, so its
	// database type does not change.
	private static object CalculateOffset(int pageSize, int page) {
		var offset = ((long)page - 1) * pageSize;
		return offset is >= int.MinValue and <= int.MaxValue ? (int)offset : offset;
	}

	public static Dictionary<string, object?> ToDictionary(object? parameters) {
		if (parameters is null) {
			return new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
		}

		// If it's already a dictionary with string keys, just wrap/copy it
		if (parameters is IDictionary<string, object?> existingDict) {
			return new Dictionary<string, object?>(existingDict, StringComparer.OrdinalIgnoreCase);
		}

		var dict = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
		foreach (var prop in parameters.GetType().GetProperties()) {
			// Skip indexer properties
			if (prop.GetIndexParameters().Length > 0) {
				continue;
			}
			dict[prop.Name] = prop.GetValue(parameters);
		}

		return dict;
	}

}