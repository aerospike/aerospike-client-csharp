/* 
 * Copyright 2012-2026 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
using System.ComponentModel;
using System.Net;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using System.Text.RegularExpressions;

namespace Aerospike.Client
{
	/// <summary>
	/// Socket connection wrapper.
	/// </summary>
	public class Connection
	{
		/// <summary>
		/// Common OpenSSL-style exception text when the peer sends a fatal TLS alert:
		/// "Received fatal alert: handshake_failure". Some stacks prefix the alert name in
		/// parentheses before this text.
		/// </summary>
		private static readonly Regex ReceivedFatalAlert = new(
			@"Received fatal alert:\s*([a-z_]+)",
			RegexOptions.IgnoreCase | RegexOptions.CultureInvariant | RegexOptions.Compiled);

		/// <summary>
		/// .NET SslStream message form: "Authentication failed because the remote party sent a TLS
		/// alert: HandshakeFailure".
		/// </summary>
		private static readonly Regex DotNetTlsAlert = new(
			@"TLS alert:\s*([A-Za-z_]+)",
			RegexOptions.IgnoreCase | RegexOptions.CultureInvariant | RegexOptions.Compiled);

		/// <summary>
		/// TLS alerts a server sends when it rejects the client certificate or the handshake.
		/// Compared after normalizing PascalCase .NET names to snake_case.
		/// </summary>
		private static readonly HashSet<string> RejectionAlerts = new(StringComparer.Ordinal)
		{
			"handshake_failure",
			"bad_certificate",
			"unsupported_certificate",
			"certificate_revoked",
			"certificate_expired",
			"certificate_unknown",
			"unknown_ca",
			"access_denied",
			"certificate_required"
		};

		/// <summary>
		/// Schannel / CERT HRESULTs observed when a peer rejects the client certificate. On Windows,
		/// SslStream often surfaces the TLS 1.3 post-handshake alert as
		/// <see cref="IOException"/> ("The decryption operation failed") wrapping a
		/// <see cref="Win32Exception"/> with one of these codes, not an alert-name string.
		/// </summary>
		private static readonly HashSet<int> RejectionNativeCodes = new()
		{
			unchecked((int)0x80090325), // SEC_E_UNTRUSTED_ROOT
			unchecked((int)0x80090327), // SEC_E_CERT_UNKNOWN
			unchecked((int)0x80090328), // SEC_E_CERT_EXPIRED
			unchecked((int)0x800B0109), // CERT_E_UNTRUSTEDROOT
			unchecked((int)0x800B0101), // CERT_E_EXPIRED
			unchecked((int)0x800B010C), // CERT_E_REVOKED
			unchecked((int)0x80092010), // CRYPT_E_REVOKED
		};

		protected internal readonly Socket socket;
		protected internal readonly Pool<Connection> pool;
		private DateTime lastUsed;
		/// <summary>True when this connection was taken from the pool for the current command.</summary>
		internal bool pooled;
		/// <summary>True after any response bytes have been read on this checkout.</summary>
		internal bool received;
		/// <summary>
		/// True after this connection has successfully read at least one application-data byte
		/// over its lifetime. Never cleared (unlike checkout-scoped <see cref="received"/>).
		/// Pooled connections are always true because they are only returned after a successful
		/// command.
		/// </summary>
		internal bool everReceived;

		/// <summary>
		/// Create socket with connection timeout.
		/// </summary>
		public Connection(IPEndPoint address, int timeoutMillis, Pool<Connection> pool)
			: this(address, timeoutMillis, null, pool)
		{

		}

		/// <summary>
		/// Create socket with connection timeout.
		/// </summary>
		public Connection(IPEndPoint address, int timeoutMillis, Node node, Pool<Connection> pool)
		{
			this.pool = pool;

			try
			{
				socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
			}
			catch (Exception e)
			{
				throw new AerospikeException.Connection(e);
			}

			try
			{
				socket.NoDelay = true;
				timeoutMillis = ApplyTimeout(timeoutMillis);

#if NETFRAMEWORK
				IAsyncResult result = socket.BeginConnect(address, null, null);
				WaitHandle wait = result.AsyncWaitHandle;

				if (wait.WaitOne(timeoutMillis))
				{
					// Connection succeeded.
					// EndConnect will automatically close AsyncWaitHandle.
					socket.EndConnect(result);
				}
				else
				{
					// Connection timed out.
					// Do not close AsyncWaitHandle. If AsyncWaitHandle is closed,
					// the disposed handle can be referenced after the timeout exception is thrown.
					// The handle will eventually get closed by the garbage collector.
					// See: https://social.msdn.microsoft.com/Forums/en-US/313cf28c-2a6d-498e-8188-7a0639dbd552/tcpclientbeginconnect-issue?forum=netfxnetcom
					throw new SocketException((int)SocketError.TimedOut);
				}
#else
				System.Threading.Tasks.Task task = socket.ConnectAsync(address);

				if (!task.Wait(timeoutMillis))
				{
					// Connection timed out.
					throw new SocketException((int)SocketError.TimedOut);
				}
#endif
				lastUsed = DateTime.UtcNow;
			}
			catch (Exception e)
			{
				//socket.Close();
				socket.Dispose();

				if (node != null)
				{
					node.IncrErrorRate();
				}
				throw new AerospikeException.Connection(e);
			}
		}

		/// <summary>
		/// Wrap an already-connected socket so FR-49 staggered connect can validate on the TCP
		/// connection that won, without opening a second one.
		/// </summary>
		internal Connection(Socket connected, int timeoutMillis, Pool<Connection> pool)
		{
			this.pool = pool;
			this.socket = connected ?? throw new ArgumentNullException(nameof(connected));

			try
			{
				socket.NoDelay = true;
				ApplyTimeout(timeoutMillis);
				lastUsed = DateTime.UtcNow;
			}
			catch (Exception e)
			{
				socket.Dispose();
				throw new AerospikeException.Connection(e);
			}
		}

		private int ApplyTimeout(int timeoutMillis)
		{
			if (timeoutMillis > 0)
			{
				socket.SendTimeout = timeoutMillis;
				socket.ReceiveTimeout = timeoutMillis;
				return timeoutMillis;
			}

			// Never allow timeoutMillis of zero (no timeout) because WaitOne returns
			// immediately when that happens!
			// Retry functionality will attempt to reconnect later.
			timeoutMillis = 2000;
			socket.SendTimeout = timeoutMillis;
			socket.ReceiveTimeout = timeoutMillis;
			return timeoutMillis;
		}

		public void SetTimeout(int timeoutMillis)
		{
			socket.SendTimeout = timeoutMillis;
			socket.ReceiveTimeout = timeoutMillis;
		}

		public virtual void Write(byte[] buffer, int length)
		{
			int pos = 0;

			while (pos < length)
			{
				int count = socket.Send(buffer, pos, length - pos, SocketFlags.None);

				if (count <= 0)
				{
					throw new SocketException((int)SocketError.ConnectionReset);
				}
				pos += count;
			}
		}

		public virtual void ReadFully(byte[] buffer, int length)
		{
			if (socket.ReceiveTimeout > 0)
			{
				// Check if data is available for reading.
				// Poll is used because the timeout value is respected under 500ms.
				// The Receive method does not timeout until after 500ms.
				if (!socket.Poll(socket.ReceiveTimeout * 1000, SelectMode.SelectRead))
				{
					throw new SocketException((int)SocketError.TimedOut);
				}
			}

			int pos = 0;

			while (pos < length)
			{
				int count = socket.Receive(buffer, pos, length - pos, SocketFlags.None);

				if (count <= 0)
				{
					throw new SocketException((int)SocketError.ConnectionReset);
				}
				received = true;
				MarkEverReceived();
				pos += count;
			}
		}

		public virtual void ReadFully(byte[] buffer, int length, byte state)
		{
			ReadFully(buffer, length, state, DateTime.MinValue);
		}

		/// <summary>
		/// Read until buffer is full. When <paramref name="deadline"/> is set, throw
		/// <see cref="ReadTimeout"/> once it passes and bound each socket wait by the time
		/// remaining until it, so a response that trickles in cannot outlast totalTimeout.
		/// </summary>
		/// <param name="buffer">receive buffer</param>
		/// <param name="length">number of bytes to read</param>
		/// <param name="state">command read state, stored in <see cref="ReadTimeout"/> on timeout</param>
		/// <param name="deadline">UTC command deadline, or <see cref="DateTime.MinValue"/> for none</param>
		public virtual void ReadFully(byte[] buffer, int length, byte state, DateTime deadline)
		{
			bool hasDeadline = deadline != DateTime.MinValue;
			int socketTimeout = socket.ReceiveTimeout;
			int count = 0;

			if (!hasDeadline && socketTimeout > 0)
			{
				// Check if data is available for reading.
				// Poll is used because the timeout value is respected under 500ms.
				// The Receive method does not timeout until after 500ms.
				if (!socket.Poll(socketTimeout * 1000, SelectMode.SelectRead))
				{
					throw new ReadTimeout(buffer, 0, length, state);
				}
			}

			int pos = 0;

			while (pos < length)
			{
				if (hasDeadline)
				{
					// Wait for data before every receive, so the whole read and not just each
					// wait is bounded by the deadline.
					int waitMillis = ReadWaitMillis(buffer, pos, length, state, socketTimeout, deadline);

					if (!socket.Poll(waitMillis * 1000, SelectMode.SelectRead))
					{
						throw new ReadTimeout(buffer, pos, length, state);
					}
				}

				try
				{
					count = socket.Receive(buffer, pos, length - pos, SocketFlags.None);
				}
				catch (SocketException se)
				{
					if (se.SocketErrorCode == SocketError.TimedOut)
					{
						throw new ReadTimeout(buffer, pos, length, state);
					}
					throw;
				}

				if (count <= 0)
				{
					throw new SocketException((int)SocketError.ConnectionReset);
				}
				received = true;
				MarkEverReceived();
				pos += count;
			}
		}

		/// <summary>
		/// Milliseconds the next socket wait may block: the time left until
		/// <paramref name="deadline"/>, capped by <paramref name="socketTimeout"/> when that is set.
		/// Throws <see cref="ReadTimeout"/> once the deadline has passed.
		/// </summary>
		internal static int ReadWaitMillis(byte[] buffer, int pos, int length, byte state, int socketTimeout, DateTime deadline)
		{
			double remaining = (deadline - DateTime.UtcNow).TotalMilliseconds;

			if (remaining <= 0)
			{
				throw new ReadTimeout(buffer, pos, length, state);
			}

			// Keep the value small enough to convert to Poll microseconds.
			long millis = Math.Min((long)Math.Ceiling(remaining), int.MaxValue / 1000);

			if (socketTimeout > 0 && socketTimeout < millis)
			{
				return socketTimeout;
			}
			return (int)millis;
		}

		/// <summary>
		/// Record that application data was read over the connection lifetime.
		/// </summary>
		protected internal void MarkEverReceived()
		{
			everReceived = true;
		}

		/// <summary>
		/// True when a post-send failure on a TLS connection that has never received application
		/// data is a peer rejection of the client certificate or handshake (R17). Under TLS 1.3,
		/// that rejection arrives as an alert on the first read after a handshake that already
		/// returned success; the server never read the command, so the write is not in-doubt.
		/// Non-rejection first-read failures (reset after the server read the command, bad MAC,
		/// timeouts) keep in-doubt.
		/// </summary>
		internal static bool IsTlsFirstReadConnectionFailure(bool isTlsConnection, bool everReceived, Exception e)
		{
			if (!isTlsConnection || everReceived || e == null)
			{
				return false;
			}

			// Timeouts after a successful send remain in-doubt: the server may have applied the write.
			if (e is AerospikeException.Timeout || IsSocketTimeout(e))
			{
				return false;
			}

			if (e is AerospikeException ae && ae.Result == ResultCode.TIMEOUT)
			{
				return false;
			}

			// Async timeout thread disposes the socket; the ensuing ObjectDisposedException is a
			// timeout race, not a TLS alert. Keep in-doubt so the write is not treated as unsent.
			if (IsObjectDisposed(e))
			{
				return false;
			}

			return IsRejectionAlert(e);
		}

		/// <summary>
		/// True when <paramref name="e"/> or a cause is a TLS fatal alert / Schannel error that
		/// means the peer rejected the client certificate or handshake.
		/// </summary>
		internal static bool IsRejectionAlert(Exception e)
		{
			for (Exception cur = e; cur != null; cur = cur.InnerException)
			{
				if (cur is Win32Exception win32 && RejectionNativeCodes.Contains(win32.NativeErrorCode))
				{
					return true;
				}

				if (IsRejectionAlertMessage(cur.Message))
				{
					return true;
				}

				// .NET sometimes wraps the alert only as AuthenticationException without the
				// "TLS alert:" prefix (callback rejection path on the peer).
				if (cur is AuthenticationException &&
					cur.Message != null &&
					cur.Message.IndexOf("certificate", StringComparison.OrdinalIgnoreCase) >= 0 &&
					cur.Message.IndexOf("reject", StringComparison.OrdinalIgnoreCase) >= 0)
				{
					return true;
				}
			}

			return false;
		}

		private static bool IsRejectionAlertMessage(string message)
		{
			if (string.IsNullOrEmpty(message))
			{
				return false;
			}

			Match receivedFatal = ReceivedFatalAlert.Match(message);

			if (receivedFatal.Success && IsRejectionAlertName(receivedFatal.Groups[1].Value))
			{
				return true;
			}

			Match dotnet = DotNetTlsAlert.Match(message);

			if (dotnet.Success && IsRejectionAlertName(dotnet.Groups[1].Value))
			{
				return true;
			}

			// Windows SslStream often reports SEC_E_UNTRUSTED_ROOT only in the message text when
			// the Win32Exception is not preserved through an AerospikeException wrapper.
			if (message.IndexOf("authority that is not trusted", StringComparison.OrdinalIgnoreCase) >= 0 ||
				message.IndexOf("certificate is revoked", StringComparison.OrdinalIgnoreCase) >= 0 ||
				message.IndexOf("certificate has expired", StringComparison.OrdinalIgnoreCase) >= 0)
			{
				return true;
			}

			return false;
		}

		/// <summary>
		/// Normalize snake_case and PascalCase alert names to the rejection set.
		/// </summary>
		internal static bool IsRejectionAlertName(string alert)
		{
			if (string.IsNullOrEmpty(alert))
			{
				return false;
			}

			string normalized = NormalizeAlertName(alert);
			return RejectionAlerts.Contains(normalized);
		}

		private static string NormalizeAlertName(string alert)
		{
			// HandshakeFailure -> handshake_failure; handshake_failure stays as-is.
			StringBuilder sb = new(alert.Length + 4);

			for (int i = 0; i < alert.Length; i++)
			{
				char c = alert[i];

				if (c >= 'A' && c <= 'Z')
				{
					if (sb.Length > 0 && sb[sb.Length - 1] != '_')
					{
						sb.Append('_');
					}

					sb.Append((char)(c - 'A' + 'a'));
				}
				else if ((c >= 'a' && c <= 'z') || c == '_')
				{
					sb.Append(c);
				}
			}

			return sb.ToString();
		}

		/// <summary>
		/// Instance form of <see cref="IsTlsFirstReadConnectionFailure(bool, bool, Exception)"/>.
		/// </summary>
		internal bool IsTlsFirstReadConnectionFailure(Exception e)
		{
			return IsTlsFirstReadConnectionFailure(this is TlsConnection, everReceived, e);
		}

		/// <summary>
		/// True when <paramref name="e"/> is a socket receive/connect timeout, including the
		/// Linux IOException-wrapper form of <see cref="SocketError.TimedOut"/>.
		/// Same detection as the former SyncCommand.IsSocketTimeout helper.
		/// </summary>
		internal static bool IsSocketTimeout(Exception e)
		{
			for (Exception cur = e; cur != null; cur = cur.InnerException)
			{
				if (cur is SocketException se && se.SocketErrorCode == SocketError.TimedOut)
				{
					return true;
				}
			}

			return false;
		}

		/// <summary>
		/// True when <paramref name="e"/> is or wraps <see cref="ObjectDisposedException"/>
		/// (async timeout thread closed the socket while a read was in flight).
		/// </summary>
		internal static bool IsObjectDisposed(Exception e)
		{
			for (Exception cur = e; cur != null; cur = cur.InnerException)
			{
				if (cur is ObjectDisposedException)
				{
					return true;
				}
			}

			return false;
		}

		public int Read(byte[] buffer, int pos, int length)
		{
			return socket.Receive(buffer, pos, length - pos, SocketFlags.None);
		}

		public virtual Stream GetStream()
		{
			return new NetworkStream(socket);
		}

		/// <summary>
		/// Is socket closed from client perspective only.
		/// </summary>
		public bool IsClosed()
		{
			return !socket.Connected;
		}

		public DateTime LastUsed
		{
			get { return lastUsed; }
		}

		public void UpdateLastUsed()
		{
			this.lastUsed = DateTime.UtcNow;
		}

		/// <summary>
		/// Shutdown and close socket.
		/// </summary>
		public virtual void Close()
		{
			try
			{
				socket.Shutdown(SocketShutdown.Both);
			}
			catch (Exception)
			{
			}
			//socket.Close();
			socket.Dispose();
		}

		/// <summary>
		/// GetHostAddresses with timeout.
		/// </summary>
		/// <param name="host">Host name.</param>
		/// <param name="timeoutMillis">Timeout in milliseconds</param>
		public static IPAddress[] GetHostAddresses(string host, int timeoutMillis)
		{
#if NETFRAMEWORK
			IAsyncResult result = Dns.BeginGetHostAddresses(host, null, null);
			WaitHandle wait = result.AsyncWaitHandle;

			if (wait.WaitOne(timeoutMillis))
			{
				// EndGetHostAddresses will automatically close AsyncWaitHandle.
				IPAddress[] addresses = Dns.EndGetHostAddresses(result);

				if (addresses.Length == 0)
				{
					throw new AerospikeException.Connection("Failed to find addresses for " + host);
				}
				return addresses;
			}
			else
			{
				// Do not close AsyncWaitHandle because the disposed handle can be referenced after 
				// the exception is thrown. The handle will eventually get closed by the garbage collector.
				// See: https://social.msdn.microsoft.com/Forums/en-US/313cf28c-2a6d-498e-8188-7a0639dbd552/tcpclientbeginconnect-issue?forum=netfxnetcom
				throw new AerospikeException.Connection("Failed to resolve " + host);
			}
#else
			System.Threading.Tasks.Task<IPAddress[]> task = Dns.GetHostAddressesAsync(host);

			if (task.Wait(timeoutMillis))
			{
				IPAddress[] addresses = task.Result;

				if (addresses.Length == 0)
				{
					throw new AerospikeException.Connection("Failed to find addresses for " + host);
				}
				return addresses;
			}
			else
			{
				throw new AerospikeException.Connection("Failed to resolve " + host);
			}
#endif
		}

		public class ReadTimeout : Exception
		{
			public readonly byte[] buffer;
			public readonly int offset;
			public readonly int length;
			public readonly byte state;

			public ReadTimeout(byte[] buffer, int offset, int length, byte state)
			{
				this.buffer = buffer;
				this.offset = offset;
				this.length = length;
				this.state = state;
			}
		}
	}
}
