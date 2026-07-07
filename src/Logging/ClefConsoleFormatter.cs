using System.Buffers;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging.Console;
using Microsoft.Extensions.Options;

namespace ReactiveDomain.StreamStore;

/// <summary>
/// Formats log entries as CLEF (Compact Log Event Format) for ingestion by Seq.
/// Each log entry is written as a single line of JSON to stdout, suitable for
/// capture and POST to /ingest/clef.
/// </summary>
public sealed class ClefConsoleFormatter : ConsoleFormatter, IDisposable {
	public const string FormatterName = "clef";

	private readonly IDisposable? _optionsReloadToken;
	private ClefConsoleFormatterOptions _options;

	public ClefConsoleFormatter(IOptionsMonitor<ClefConsoleFormatterOptions> options)
		: base(FormatterName) {
		_optionsReloadToken = options.OnChange(o => _options = o);
		_options = options.CurrentValue;
	}

	public override void Write<TState>(
		in LogEntry<TState> logEntry,
		IExternalScopeProvider? scopeProvider,
		TextWriter textWriter) {
		var buffer = new ArrayBufferWriter<byte>();
		using var writer = new Utf8JsonWriter(buffer);

		writer.WriteStartObject();

		// @t — timestamp (required)
		var timestamp = _options.UseUtcTimestamp
			? DateTimeOffset.UtcNow
			: DateTimeOffset.Now;
		writer.WriteString("@t", timestamp.ToString("O"));

		// @l — level (omit for Information since absence implies informational)
		var level = MapLevel(logEntry.LogLevel);
		if (level is not null)
			writer.WriteString("@l", level);

		// @mt / @m — prefer message template if available via structured logging,
		// otherwise fall back to the fully-rendered message.
		var message = logEntry.Formatter(logEntry.State, logEntry.Exception);
		writer.WriteString("@m", message);

		// @i — event id (omit if zero, which is the "no id" default)
		if (logEntry.EventId.Id != 0)
			writer.WriteNumber("@i", logEntry.EventId.Id);

		if (logEntry.EventId.Name is { Length: > 0 } eventName)
			writer.WriteString("EventName", eventName);

		// @x — exception
		if (logEntry.Exception is { } ex)
			writer.WriteString("@x", ex.ToString());

		// Structured properties from ILogger<T> state (e.g. from LoggerMessage.Define)
		if (logEntry.State is IReadOnlyList<KeyValuePair<string, object?>> stateProps) {
			foreach (var (key, value) in stateProps) {
				// {OriginalFormat} holds the message template — promote it to @mt
				if (key == "{OriginalFormat}") {
					writer.WriteString("@mt", value?.ToString());
					continue;
				}

				WriteProperty(writer, key, value);
			}
		}

		// Scope properties (e.g. using (logger.BeginScope(...)))
		scopeProvider?.ForEachScope((scope, w) => {
			if (scope is IReadOnlyList<KeyValuePair<string, object?>> scopeProps) {
				foreach (var (key, value) in scopeProps)
					WriteProperty(w, key, value);
			} else if (scope is not null) {
				w.WriteString("Scope", scope.ToString());
			}
		}, writer);

		// Category (logger name)
		if (_options.IncludeCategory && logEntry.Category is { Length: > 0 })
			writer.WriteString("SourceContext", $"{_options.CategoryPrefix}{logEntry.Category}");

		writer.WriteEndObject();
		writer.Flush();

		var utf8 = buffer.WrittenSpan;
		var maxCharCount = Encoding.UTF8.GetMaxCharCount(utf8.Length);
		var chars = ArrayPool<char>.Shared.Rent(maxCharCount);
		try {
			var charCount = Encoding.UTF8.GetChars(utf8, chars);
			textWriter.WriteLine(chars.AsSpan(0, charCount));
		} finally {
			ArrayPool<char>.Shared.Return(chars);
		}
	}

	private static void WriteProperty(Utf8JsonWriter writer, string key, object? value) {
		// Sanitize key — CLEF uses @-prefix for reified properties; escape leading @ in user keys
		var safeKey = key.StartsWith('@') ? "@" + key : key;

		switch (value) {
			case null:
				writer.WriteNull(safeKey);
				break;
			case bool b:
				writer.WriteBoolean(safeKey, b);
				break;
			case int i:
				writer.WriteNumber(safeKey, i);
				break;
			case long l:
				writer.WriteNumber(safeKey, l);
				break;
			case double d:
				writer.WriteNumber(safeKey, d);
				break;
			case decimal dec:
				writer.WriteNumber(safeKey, dec);
				break;
			case DateTime dt:
				writer.WriteString(safeKey, dt.ToString("O"));
				break;
			case DateTimeOffset dto:
				writer.WriteString(safeKey, dto.ToString("O"));
				break;
			default:
				writer.WriteString(safeKey, value.ToString());
				break;
		}
	}

	private static string? MapLevel(LogLevel level) => level switch {
		LogLevel.Trace => "Verbose",
		LogLevel.Debug => "Debug",
		LogLevel.Information => "Information",
		LogLevel.Warning => "Warning",
		LogLevel.Error => "Error",
		LogLevel.Critical => "Fatal",
		_ => null
	};

	public void Dispose() => _optionsReloadToken?.Dispose();
}
