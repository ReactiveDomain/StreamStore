using System.Security.Cryptography;
using System.Text;

namespace ReactiveDomain.StreamStore;

public class DeterministicGuidGenerator(Guid @namespace, int version = 5) {
	private readonly byte[] _namespace = @namespace.ToByteArray();

	public static readonly DeterministicGuidGenerator Dns = new(Namespaces.Dns);
	public static readonly DeterministicGuidGenerator Url = new(Namespaces.Url);
	public static readonly DeterministicGuidGenerator IsoOid = new(Namespaces.IsoOid);
	public static readonly DeterministicGuidGenerator X500Dn = new(Namespaces.X500Dn);

	public Guid Create(ReadOnlySpan<byte> name) {
		ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(name.Length, 0);
		if (version != 3 && version != 5)
			throw new ArgumentException("Version must be 3 or 5", nameof(version));
		Span<byte> @namespace = stackalloc byte[16];
		_namespace.CopyTo(@namespace);

		Span<byte> combinedBytes = stackalloc byte[@namespace.Length + name.Length];

		@namespace.CopyTo(combinedBytes);
		name.CopyTo(combinedBytes[@namespace.Length..]);

		Span<byte> newGuid = stackalloc byte[version == 3 ? 16 : 20];

		if (version == 3) {
			MD5.TryHashData(combinedBytes, newGuid, out _);
		} else {
			SHA1.TryHashData(combinedBytes, newGuid, out _);
		}

		// set the four most significant bits (bits 12 through 15) of the time_hi_and_version
		// field to the appropriate 4-bit version number from Section 4.1.3 (step 8)
		newGuid[6] = (byte)((newGuid[6] & 0x0F) | (version << 4));

		// set the two most significant bits (bits 6 and 7) of the clock_seq_hi_and_reserved
		// to zero and one, respectively (step 10)
		newGuid[8] = (byte)((newGuid[8] & 0x3F) | 0x80);

		SwapByteOrder(newGuid);

		return new Guid(newGuid[..16]);
	}

	public Guid Create(string name) {
		ArgumentException.ThrowIfNullOrEmpty(name);

		var length = Encoding.UTF8.GetByteCount(name);

		Span<byte> nameBytes = length <= 1024 ? stackalloc byte[length] : new byte[length];

		Encoding.UTF8.GetBytes(name, nameBytes);

		return Create(nameBytes);
	}

	// Converts a GUID (expressed as a byte array) to/from network order (MSB-first).
	private static void SwapByteOrder(Span<byte> guid) {
		SwapBytes(guid, 0, 3);
		SwapBytes(guid, 1, 2);
		SwapBytes(guid, 4, 5);
		SwapBytes(guid, 6, 7);
	}

	private static void SwapBytes(Span<byte> guid, int left, int right) =>
		(guid[left], guid[right]) = (guid[right], guid[left]);

	private static class Namespaces {
		/// <summary>
		/// The namespace for fully-qualified domain names (from RFC 4122, Appendix C).
		/// </summary>
		public static readonly Guid Dns = new("6ba7b810-9dad-11d1-80b4-00c04fd430c8");

		/// <summary>
		/// The namespace for URLs (from RFC 4122, Appendix C).
		/// </summary>
		public static readonly Guid Url = new("6ba7b811-9dad-11d1-80b4-00c04fd430c8");

		/// <summary>
		/// The namespace for ISO OIDs (from RFC 4122, Appendix C).
		/// </summary>
		public static readonly Guid IsoOid = new("6ba7b812-9dad-11d1-80b4-00c04fd430c8");

		/// <summary>
		/// The namespace for X.500 DN (from RFC 4122, Appendix C).
		/// </summary>
		public static readonly Guid X500Dn = new("6ba7b814-9dad-11d1-80b4-00c04fd430c8");
	}
}
