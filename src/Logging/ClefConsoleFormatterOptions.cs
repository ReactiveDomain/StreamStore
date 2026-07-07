using Microsoft.Extensions.Logging.Console;

namespace ReactiveDomain.StreamStore;

public class ClefConsoleFormatterOptions : ConsoleFormatterOptions {
	/// <summary>
	/// Include the logger category name as a property.
	/// Defaults to true.
	/// </summary>
	public bool IncludeCategory { get; set; } = true;

	public string? CategoryPrefix { get; set; } = null;
}
