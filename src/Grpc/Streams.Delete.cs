// Copyright (c) Event Store Ltd and/or licensed to Event Store Ltd under one or more agreements.
// Event Store Ltd licenses this file to you under the Event Store License v2 (see LICENSE.md).

using System.Data;
using Grpc.Core;
using Microsoft.Data.Sqlite;
using PowerModels.Persistence.Streams;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	public override async Task<DeleteResp> Delete(DeleteReq request, ServerCallContext context) {
		var options = request.Options;
		var streamName = options.StreamIdentifier;
		var expectedVersion = options.ExpectedStreamRevisionCase switch {
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.Revision => Convert.ToInt64(options.Revision),
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.Any => -2,
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.StreamExists => -3,
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.NoStream => -1,
			_ => throw RpcExceptions.InvalidArgument(options.ExpectedStreamRevisionCase)
		};

		var tcs = new TaskCompletionSource<DeleteResp>();
		await _writes.Writer.WriteAsync(new WriteMessage.Delete(StreamName.Create(streamName.StreamName),
			expectedVersion, tcs));
		return await tcs.Task;
	}

	public override async Task<TombstoneResp> Tombstone(TombstoneReq request, ServerCallContext context) {
		var options = request.Options;
		var streamName = options.StreamIdentifier;
		var expectedVersion = options.ExpectedStreamRevisionCase switch {
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.Revision => Convert.ToInt64(options.Revision),
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.Any => -2,
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.StreamExists => -3,
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.NoStream => -1,
			_ => throw RpcExceptions.InvalidArgument(options.ExpectedStreamRevisionCase)
		};

		await Task.Yield();

		throw new NotSupportedException();
	}

	private DeleteResp DeleteStreamInternal(StreamName streamName, long expectedVersion) {
		using var transaction = _writeConnection.BeginTransaction(IsolationLevel.Serializable);
		using var command = new SqliteCommand { Connection = _writeConnection, Transaction = transaction };

		var (streamIdInternal, revision, _) = GetOrCreateStreamHeader(command, streamName);

		if (expectedVersion != -2 && expectedVersion != revision) {
			throw RpcExceptions.WrongExpectedVersion("delete", streamName.ToString(), expectedVersion, revision);
		}

		command.CommandText =
			// language=SQLite
			"""
			DELETE
			FROM messages
			WHERE stream_id_internal = @id;
			""";
		command.Parameters.AddWithValue("@id", streamIdInternal);
		command.ExecuteNonQueryLogged(_logger);

		command.Parameters.Clear();

		command.CommandText =
			// language=SQLite
			"""
			DELETE
			FROM streams
			WHERE id = @id;
			""";
		command.Parameters.AddWithValue("@id", streamIdInternal);
		command.ExecuteNonQueryLogged(_logger);

		command.Parameters.Clear();
		return new DeleteResp {
			NoPosition = new Empty()
		};
	}
}
