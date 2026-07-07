using System.Data.Common;

namespace ReactiveDomain.StreamStore;

internal static class DbCommandExtensions {
	extension(DbCommand command) {
		public DbDataReader ExecuteReaderLogged(ILogger logger) {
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

		public DbParameter AddWithValue(string name, object? value) {
			var parameter = command.CreateParameter();
			parameter.ParameterName = name;
			parameter.Value = value ?? DBNull.Value;
			command.Parameters.Add(parameter);
			return parameter;
		}

		private void LogCommand(ILogger logger) {
			if (!logger.IsEnabled(LogLevel.Trace))
				return;
			using var scope = logger.BeginScope(GetParameters(command.Parameters));
			logger.LogTrace("Executing command: {commandText}", command.CommandText);
		}
	}

	private static IReadOnlyList<KeyValuePair<string, object?>> GetParameters(DbParameterCollection parameters) {
		var result = new List<KeyValuePair<string, object?>>();
		foreach (DbParameter parameter in parameters) {
			result.Add(new KeyValuePair<string, object?>(parameter.ParameterName, parameter.Value));
		}

		return result;
	}
}
