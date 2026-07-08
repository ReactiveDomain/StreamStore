using Microsoft.Data.Sqlite;

namespace ReactiveDomain.StreamStore;

internal static class SqliteCommandExtensions {
	extension(SqliteCommand command) {
		public SqliteDataReader ExecuteReaderLogged(ILogger logger) {
			command.LogCommand(logger);
			try {
				return command.ExecuteReader();
			} catch (Exception ex) {
				using var scope = logger.BeginScope(GetParameters(command.Parameters));
				logger.LogError(ex, "Executing command: {commandText}", command.CommandText);
				throw;
			}
		}

		public object? ExecuteScalarLogged(ILogger logger) {
			command.LogCommand(logger);
			try {
				return command.ExecuteScalar();
			} catch (Exception ex) {
				using var scope = logger.BeginScope(GetParameters(command.Parameters));
				logger.LogError(ex, "Executing command: {commandText}", command.CommandText);
				throw;
			}
		}

		public int ExecuteNonQueryLogged(ILogger logger) {
			command.LogCommand(logger);
			try {
				return command.ExecuteNonQuery();
			} catch (Exception ex) {
				using var scope = logger.BeginScope(GetParameters(command.Parameters));
				logger.LogError(ex, "Executing command: {commandText}", command.CommandText);
				throw;
			}
		}

		private void LogCommand(ILogger logger) {
			if (!logger.IsEnabled(LogLevel.Trace))
				return;
			using var scope = logger.BeginScope(GetParameters(command.Parameters));
			logger.LogTrace("Executing command: {commandText}", command.CommandText);
		}
	}

	private static IReadOnlyList<KeyValuePair<string, object?>> GetParameters(SqliteParameterCollection parameters) =>
		parameters.OfType<SqliteParameter>()
			.Select(parameter => new KeyValuePair<string, object?>(parameter.ParameterName, parameter.Value))
			.ToList();
}
