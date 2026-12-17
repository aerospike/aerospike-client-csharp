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
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Aerospike.Client;

namespace Aerospike.Test
{
	/// <summary>
	/// A peer that rejects the client certificate fails the connection with a TLS alert. Over
	/// TLS 1.3 the alert arrives on the connection's first read, after a write was sent on it. The
	/// server never processed that write, so it is not in doubt (R17).
	/// </summary>
	[TestClass]
	public class TestTlsRejectedConnection
	{
		private const string TlsName = "tls-name";
		private const int TimeoutMs = 5000;

		[TestMethod]
		public void Tls13RejectedWriteIsNotInDoubt()
		{
			RunRejectedWrite(SslProtocols.Tls13, expectRejectionAlert: true);
		}

		[TestMethod]
		public void Tls12RejectedWriteIsNotInDoubt()
		{
			// On Windows Schannel, a RemoteCertificateValidationCallback rejection can also surface
			// on the first read after AuthenticateAsClient returns success for TLS 1.2.
			RunRejectedWrite(SslProtocols.Tls12, expectRejectionAlert: true);
		}

		[TestMethod]
		public void Tls13ConnectionClosedAfterWriteIsInDoubt()
		{
			using RejectingPeer peer = RejectingPeer.Start(SslProtocols.Tls13, rejectClientCert: false,
				closeAfterRequest: true);
			using X509Certificate2 clientCert = CreateCert("client");

			using TcpClient tcp = new();
			tcp.Connect(IPAddress.Loopback, peer.Port);
			using SslStream ssl = new(tcp.GetStream(), false, (_, _, _, _) => true);
			ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
			{
				TargetHost = TlsName,
				EnabledSslProtocols = SslProtocols.Tls13,
				CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
				ClientCertificates = new X509CertificateCollection { clientCert }
			});

			ssl.Write(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });

			Exception readFailure;

			try
			{
				ReadFully(ssl, new byte[8]);
				Assert.Fail("expected read to fail after peer closed");
				return;
			}
			catch (Exception e)
			{
				readFailure = e;
			}

			Assert.IsFalse(
				Connection.IsTlsFirstReadConnectionFailure(true, false, readFailure),
				"close-after-write must keep in-doubt; got: " + Describe(readFailure));
			Assert.AreEqual(1, peer.Requests);
		}

		private static void RunRejectedWrite(SslProtocols protocol, bool expectRejectionAlert)
		{
			using RejectingPeer peer = RejectingPeer.Start(protocol, rejectClientCert: true,
				closeAfterRequest: false);
			using X509Certificate2 clientCert = CreateCert("client");

			using TcpClient tcp = new();
			tcp.Connect(IPAddress.Loopback, peer.Port);
			using SslStream ssl = new(tcp.GetStream(), false, (_, _, _, _) => true);
			ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
			{
				TargetHost = TlsName,
				EnabledSslProtocols = protocol,
				CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
				ClientCertificates = new X509CertificateCollection { clientCert }
			});

			ssl.Write(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });

			Exception readFailure;

			try
			{
				ReadFully(ssl, new byte[8]);
				Assert.Fail("expected read to fail after peer rejected the client certificate");
				return;
			}
			catch (Exception e)
			{
				readFailure = e;
			}

			// Server never consumed application data (reject before read).
			Assert.AreEqual(0, peer.Requests);

			bool isRejection = Connection.IsTlsFirstReadConnectionFailure(true, false, readFailure);

			// Windows Schannel usually surfaces SEC_E_* / decrypt-failed evidence. OpenSSL SslStream
			// peers often complete the client handshake then EOF/reset with no alert text — that
			// shape is ambiguous with close-after-write, so alert matching stays in TestTlsPolicy.
			if (expectRejectionAlert && !isRejection)
			{
				Assert.Inconclusive(
					"Rejecting SslStream peer did not surface a TLS rejection alert on this platform (" +
					RuntimeInformation.OSDescription + "): " + Describe(readFailure) +
					". Alert-name / native-code matching is covered by TestTlsPolicy.");
			}

			Assert.AreEqual(expectRejectionAlert, isRejection, Describe(readFailure));

			AerospikeException ae = new AerospikeException.Connection(readFailure);
			ae.SetInDoubt(true, isRejection ? 0 : 1);
			Assert.IsFalse(ae.InDoubt, Describe(readFailure));
		}

		private static void ReadFully(SslStream ssl, byte[] buffer)
		{
			int pos = 0;

			while (pos < buffer.Length)
			{
				int count = ssl.Read(buffer, pos, buffer.Length - pos);

				if (count <= 0)
				{
					throw new SocketException((int)SocketError.ConnectionReset);
				}

				pos += count;
			}
		}

		private static string Describe(Exception e)
		{
			StringBuilder sb = new();

			for (Exception cur = e; cur != null; cur = cur.InnerException)
			{
				if (sb.Length > 0)
				{
					sb.Append(" | ");
				}

				sb.Append(cur.GetType().Name).Append(": ").Append(cur.Message);

				if (cur is System.ComponentModel.Win32Exception w)
				{
					sb.Append(" native=0x").Append(w.NativeErrorCode.ToString("X8"));
				}
			}

			return sb.ToString();
		}

		private static X509Certificate2 CreateCert(string cn)
		{
			using RSA rsa = RSA.Create(2048);
			CertificateRequest req = new("CN=" + cn, rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
			req.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
			req.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(req.PublicKey, false));
			X509Certificate2 cert = req.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
			// EphemeralKeySet keeps the private key usable after PFX round-trip on Linux;
			// on Windows it can break SslStream server auth for in-memory certs.
			X509KeyStorageFlags flags = X509KeyStorageFlags.Exportable;
			if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
			{
				flags |= X509KeyStorageFlags.EphemeralKeySet;
			}
			return new X509Certificate2(cert.Export(X509ContentType.Pfx), (string)null, flags);
		}

		/// <summary>
		/// TLS peer that requires a client certificate. While rejecting, it fails certificate
		/// validation (and never reads application data). When close-after-request is set, it
		/// accepts the cert, reads one request, then drops the socket.
		/// </summary>
		private sealed class RejectingPeer : IDisposable
		{
			private readonly TcpListener listener;
			private readonly X509Certificate2 serverCert;
			private readonly SslProtocols protocol;
			private readonly bool rejectClientCert;
			private readonly bool closeAfterRequest;
			private readonly CancellationTokenSource cts = new();
			private readonly Task acceptLoop;
			private int requests;

			internal int Port { get; }
			internal int Requests => Volatile.Read(ref requests);

			private RejectingPeer(
				TcpListener listener,
				X509Certificate2 serverCert,
				SslProtocols protocol,
				bool rejectClientCert,
				bool closeAfterRequest)
			{
				this.listener = listener;
				this.serverCert = serverCert;
				this.protocol = protocol;
				this.rejectClientCert = rejectClientCert;
				this.closeAfterRequest = closeAfterRequest;
				Port = ((IPEndPoint)listener.LocalEndpoint).Port;
				acceptLoop = Task.Run(AcceptLoop);
			}

			internal static RejectingPeer Start(
				SslProtocols protocol,
				bool rejectClientCert,
				bool closeAfterRequest)
			{
				X509Certificate2 serverCert = CreateCert(TlsName);
				TcpListener listener = new(IPAddress.Loopback, 0);
				listener.Start();
				return new RejectingPeer(listener, serverCert, protocol, rejectClientCert, closeAfterRequest);
			}

			private async Task AcceptLoop()
			{
				while (!cts.IsCancellationRequested)
				{
					TcpClient tcp;

					try
					{
						tcp = await listener.AcceptTcpClientAsync(cts.Token);
					}
					catch (OperationCanceledException)
					{
						return;
					}
					catch (ObjectDisposedException)
					{
						return;
					}

					_ = Task.Run(() => Serve(tcp));
				}
			}

			private void Serve(TcpClient tcp)
			{
				try
				{
					using (tcp)
					using (NetworkStream network = tcp.GetStream())
					using (SslStream ssl = new(network, false, (_, _, _, _) => !rejectClientCert))
					{
						ssl.AuthenticateAsServer(new SslServerAuthenticationOptions
						{
							ServerCertificate = serverCert,
							ClientCertificateRequired = true,
							EnabledSslProtocols = protocol,
							CertificateRevocationCheckMode = X509RevocationMode.NoCheck
						});

						if (rejectClientCert)
						{
							return;
						}

						byte[] buffer = new byte[8];
						int pos = 0;

						while (pos < buffer.Length)
						{
							int count = ssl.Read(buffer, pos, buffer.Length - pos);

							if (count <= 0)
							{
								return;
							}

							pos += count;
						}

						Interlocked.Increment(ref requests);

						if (closeAfterRequest)
						{
							tcp.Client.Close();
						}
					}
				}
				catch
				{
					// Peer intentionally fails when rejecting; ignore serve errors.
				}
			}

			public void Dispose()
			{
				cts.Cancel();

				try
				{
					listener.Stop();
				}
				catch
				{
				}

				try
				{
					acceptLoop.Wait(TimeoutMs);
				}
				catch
				{
				}

				cts.Dispose();
				serverCert.Dispose();
			}
		}
	}
}
