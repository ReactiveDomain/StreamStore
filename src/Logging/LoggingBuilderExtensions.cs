using Microsoft.Extensions.Logging.Console;

namespace ReactiveDomain.StreamStore;

public static class LoggingBuilderExtensions {
	public static ILoggingBuilder ConfigureLogging(this ILoggingBuilder builder, LogLevel logLevel, string logFormat,
		string? categoryPrefix = null) {
		builder
			.ClearProviders()
			.AddConsole(options => options.FormatterName = logFormat)
			.AddFilter("Microsoft", LogLevel.Information)
			.AddFilter("Grpc.Net.Client.Internal.GrpcCall", LogLevel.Warning)
			.SetMinimumLevel(logLevel).Services
			.AddSingleton<ConsoleFormatter, SerilogLikeFormatter>()
			.Configure<ClefConsoleFormatterOptions>(options => options.CategoryPrefix = categoryPrefix)
			.AddSingleton<ConsoleFormatter, ClefConsoleFormatter>();

		return builder;
	}
}
