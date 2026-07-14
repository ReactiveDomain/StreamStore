using Google.Protobuf;
using Grpc.Core;
using KurrentDB.Client;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// Base for the backup tests. xUnit creates a fresh instance per test, so each test gets its own
// SQLite database file and in-process Streams service. The service is driven directly (no Kestrel /
// gRPC transport), mirroring in_process_live_subscription_probe — this is what lets the tests reach
// the server-only backup surface (TakeBackupAsync / StopAcceptingWrites), which has no gRPC endpoint.
public abstract class BackupHarness : IDisposable {
	private readonly FileInfo _databaseFile = new(Path.GetTempFileName());
	private readonly List<string> _tempFiles = [];

	protected Grpc.Streams Streams { get; }

	protected BackupHarness() {
		TrackDatabaseFiles(_databaseFile.FullName);
		Streams = NewStore(_databaseFile);
	}

	// Opens a Streams service over an existing database file. Used by the "reopen the backup as a
	// working store" test; the caller owns disposing the returned instance.
	protected static Grpc.Streams NewStore(FileInfo databaseFile) =>
		new(new ReactiveDomain.StreamStore.Storage.SqliteStorageEngine(databaseFile),
			new SystemClock(), NullLogger<Grpc.Streams>.Instance);

	// A temp path for a backup file. Cleaned up on Dispose along with its -wal/-shm siblings, which
	// appear if the backup is later reopened as a live (WAL-mode) store.
	protected FileInfo NewBackupPath() {
		var path = Path.Combine(Path.GetTempPath(), $"streamstore-backup-{Guid.NewGuid():N}.db");
		TrackDatabaseFiles(path);
		return new FileInfo(path);
	}

	private void TrackDatabaseFiles(string path) {
		_tempFiles.Add(path);
		_tempFiles.Add(path + "-wal");
		_tempFiles.Add(path + "-shm");
	}

	// Appends `count` events to `stream` and returns them as written, so a test can assert the backup
	// preserved their ids, data and order. Each event gets a deterministic id (derived from `seed`) and
	// a distinct JSON body. expectedVersion follows the gRPC convention: -1 = NoStream, -2 = Any,
	// >= 0 = explicit revision. `target` defaults to this harness's store but can be a reopened backup.
	protected async Task<IReadOnlyList<WrittenEvent>> AppendEvents(string stream, int count,
		long expectedVersion = -1, int seed = 0, string type = UserEventType, Grpc.Streams? target = null) {
		var requests = new List<AppendReq> { new() { Options = BuildOptions(stream, expectedVersion) } };
		var written = new List<WrittenEvent>();

		for (var i = 0; i < count; i++) {
			long msb = seed + i + 1;
			long lsb = (seed + i + 1) * 1000L;
			var id = Uuid.FromInt64(msb, lsb);
			var data = ByteString.CopyFromUtf8($"{{\"seed\":{seed},\"i\":{i}}}");

			requests.Add(new AppendReq {
				ProposedMessage = new AppendReq.Types.ProposedMessage {
					Id = new UUID {
						Structured = new UUID.Types.Structured { MostSignificantBits = msb, LeastSignificantBits = lsb }
					},
					Data = data,
					CustomMetadata = ByteString.Empty,
					Metadata = {
						{ Constants.Metadata.Type, type },
						{ Constants.Metadata.ContentType, Constants.Metadata.ContentTypes.ApplicationJson }
					}
				}
			});

			written.Add(new WrittenEvent(id.ToGuid(), data.ToByteArray(), type));
		}

		var response = await (target ?? Streams).Append(new ListAsyncStreamReader<AppendReq>(requests),
			new FakeServerCallContext(CancellationToken.None));

		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
		return written;
	}

	private static AppendReq.Types.Options BuildOptions(string stream, long expectedVersion) {
		var options = new AppendReq.Types.Options {
			StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) }
		};

		switch (expectedVersion) {
			case -1:
				options.NoStream = new Empty();
				break;
			case -2:
				options.Any = new Empty();
				break;
			case -3:
				options.StreamExists = new Empty();
				break;
			default:
				options.Revision = (ulong)expectedVersion;
				break;
		}

		return options;
	}

	public const string UserEventType = "user-event";

	// Reads the user events (filtered by type, so the $et-/$ce- link rows are excluded) from a database
	// file in position order, opening it as an independent read-only connection.
	protected static IReadOnlyList<WrittenEvent> ReadUserEvents(FileInfo file, string type = UserEventType) {
		using var connection = OpenReadOnly(file);
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT event_id, data, type FROM messages WHERE type = $type ORDER BY [position]";
		command.Parameters.AddWithValue("$type", type);

		var events = new List<WrittenEvent>();
		using var reader = command.ExecuteReader();
		while (reader.Read()) {
			events.Add(new WrittenEvent(new Guid((byte[])reader.GetValue(0)), (byte[])reader.GetValue(1),
				reader.GetString(2)));
		}

		return events;
	}

	// Total row count in the messages table (user events plus the link rows) of a database file.
	protected static long CountMessages(FileInfo file) {
		using var connection = OpenReadOnly(file);
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT COUNT(*) FROM messages";
		return (long)command.ExecuteScalar()!;
	}

	// Asserts two user-event sequences match on id, type, data bytes and order. Record equality can't be
	// used because byte[] members compare by reference, so the payload is compared with SequenceEqual.
	protected static void AssertSameEvents(IReadOnlyList<WrittenEvent> expected,
		IReadOnlyList<WrittenEvent> actual) {
		Assert.Equal(expected.Count, actual.Count);
		for (var i = 0; i < expected.Count; i++) {
			Assert.Equal(expected[i].EventId, actual[i].EventId);
			Assert.Equal(expected[i].Type, actual[i].Type);
			Assert.True(expected[i].Data.AsSpan().SequenceEqual(actual[i].Data),
				$"event {i} data differs from what was written");
		}
	}

	private static SqliteConnection OpenReadOnly(FileInfo file) {
		file.Refresh();
		// Pooling off so disposing the connection releases the file handle and Dispose can delete it.
		var connection = new SqliteConnection(new SqliteConnectionStringBuilder {
			DataSource = file.FullName,
			Mode = SqliteOpenMode.ReadOnly,
			Pooling = false
		}.ToString());
		connection.Open();
		return connection;
	}

	public virtual void Dispose() {
		Streams.Dispose();
		// Pooled read connections keep file handles alive; clear them so the temp files can be deleted.
		SqliteConnection.ClearAllPools();
		foreach (var path in _tempFiles) {
			try {
				File.Delete(path);
			} catch {
				// best effort; the temp directory is reclaimed eventually
			}
		}

		GC.SuppressFinalize(this);
	}

	protected sealed record WrittenEvent(Guid EventId, byte[] Data, string Type);
}

// Minimal IAsyncStreamReader over an in-memory list, so the in-process Append call can consume a
// request stream without the gRPC transport.
file sealed class ListAsyncStreamReader<T>(IEnumerable<T> items) : IAsyncStreamReader<T> {
	private readonly IEnumerator<T> _enumerator = items.GetEnumerator();
	public T Current => _enumerator.Current;
	public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromResult(_enumerator.MoveNext());
}

// Bare ServerCallContext carrying only a cancellation token; enough for the in-process Append path.
file sealed class FakeServerCallContext(CancellationToken cancellationToken) : ServerCallContext {
	protected override string MethodCore => string.Empty;
	protected override string HostCore => string.Empty;
	protected override string PeerCore => string.Empty;
	protected override DateTime DeadlineCore => DateTime.MaxValue;
	protected override Metadata RequestHeadersCore { get; } = new();
	protected override CancellationToken CancellationTokenCore => cancellationToken;
	protected override Metadata ResponseTrailersCore { get; } = new();
	protected override Status StatusCore { get; set; }
	protected override WriteOptions? WriteOptionsCore { get; set; }
	protected override AuthContext AuthContextCore { get; } = new(string.Empty, new());

	protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) =>
		throw new NotSupportedException();

	protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => Task.CompletedTask;
}
