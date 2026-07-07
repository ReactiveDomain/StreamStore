using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Console;

namespace ReactiveDomain.StreamStore;

/// <summary>
/// Extension methods to register the CLEF formatter.
/// </summary>
public static class ClefConsoleFormatterExtensions {
	public static ILoggingBuilder AddClefConsoleFormatter(
		this ILoggingBuilder builder,
		Action<ClefConsoleFormatterOptions>? configure = null) {
		builder.AddConsole(o => o.FormatterName = ClefConsoleFormatter.FormatterName);
		builder.AddConsoleFormatter<ClefConsoleFormatter, ClefConsoleFormatterOptions>(o => {
			o.UseUtcTimestamp = true;
			configure?.Invoke(o);
		});
		return builder;
	}
}

public class SerilogLikeFormatter() : ConsoleFormatter(Name) {
	public new const string Name = "serilog-like";

	public override void Write<TState>(in LogEntry<TState> logEntry, IExternalScopeProvider? scopeProvider,
		TextWriter textWriter) {
		// 1. [{Timestamp:HH:mm:ss} {Level:u3}]
		var timestamp = DateTime.Now.ToString("HH:mm:ss");
		var level = logEntry.LogLevel.ToString().Substring(0, 3).ToUpper();
		textWriter.Write($"[{timestamp} {level}] ");

		// 2. [{SourceContext}]
		textWriter.Write($"[{logEntry.Category}] ");

		// 3. {Message:lj}
		var message = logEntry.Formatter(logEntry.State, logEntry.Exception);
		textWriter.Write($"{message} ");

		// 4. {Properties:j} (Simplified version for AOT compatibility)
		if (logEntry.State is IEnumerable<KeyValuePair<string, object>> properties) {
			textWriter.Write("{");
			var first = true;
			foreach (var prop in properties) {
				if (prop.Key == "{OriginalFormat}")
					continue;
				if (!first)
					textWriter.Write(", ");
				textWriter.Write($"\"{prop.Key}\": \"{prop.Value}\"");
				first = false;
			}

			textWriter.Write("}");
		}

		textWriter.WriteLine();

		// 5. {Exception}
		if (logEntry.Exception != null) {
			textWriter.WriteLine(logEntry.Exception.ToString());
		}
	}
}
