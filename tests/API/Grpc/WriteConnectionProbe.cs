using System.Data.Common;
using System.Reflection;
using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore;

// Wraps a real engine to count the write connections the writer asks for, and to simulate the store going away.
public class WriteConnectionProbe : DispatchProxy {
	private IStorageEngine _inner = null!;
	private int _requested;

	public int Requested => Volatile.Read(ref _requested);
	private volatile bool _down;

	// Runs before each engine call with the member's name, so a test can block or fail the write at that point.
	public Action<string>? Before { get; set; }

	// Supplies the writer's next connections in place of the engine's.
	public Func<DbConnection>? ConnectInstead { get; set; }

	private DbConnection? _latest;

	public static (IStorageEngine Engine, WriteConnectionProbe Probe) Around(IStorageEngine inner) {
		var engine = Create<IStorageEngine, WriteConnectionProbe>();
		var probe = (WriteConnectionProbe)(object)engine;
		probe._inner = inner;
		return (engine, probe);
	}

	// Drops the connection the writer may be holding and refuses new ones. Call only while no write is in progress.
	public void TakeStoreDown() {
		_down = true;
		_latest?.Close();
	}

	public void BringStoreBack() => _down = false;

	protected override object? Invoke(MethodInfo? method, object?[]? args) {
		Before?.Invoke(method!.Name);
		if (method!.Name == nameof(IStorageEngine.CreateWriteConnection)) {
			Interlocked.Increment(ref _requested);
			if (_down) {
				throw new StoreUnreachableException();
			}

			if (ConnectInstead is { } connect) {
				return connect();
			}
		}

		var result = method.Invoke(_inner, BindingFlags.DoNotWrapExceptions, null, args, null);
		if (method.Name == nameof(IStorageEngine.CreateWriteConnection)) {
			_latest = (DbConnection)result!;
		}

		return result;
	}

	private sealed class StoreUnreachableException() : DbException("store unreachable");
}
