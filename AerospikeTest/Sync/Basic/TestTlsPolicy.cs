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
using System.Net.Sockets;
using System.Security.Authentication;
using Aerospike.Client;

namespace Aerospike.Test
{
	[TestClass]
	public class TestTlsPolicy
	{
		[TestMethod]
		public void DefaultProtocolsOfferTls12AndTls13()
		{
			TlsPolicy policy = new();

			Assert.AreEqual(SslProtocols.Tls12 | SslProtocols.Tls13, policy.protocols);
		}

		[TestMethod]
		public void ProtocolStringParsesTls13()
		{
			TlsPolicy policy = new("Tls13", null, null, false);

			Assert.AreEqual(SslProtocols.Tls13, policy.protocols);
		}

		[TestMethod]
		public void ProtocolStringParsesTls12AndTls13()
		{
			TlsPolicy policy = new("Tls12,Tls13", null, null, false);

			Assert.AreEqual(SslProtocols.Tls12 | SslProtocols.Tls13, policy.protocols);
		}

		[TestMethod]
		public void RejectionAlertNamesMatchSnakeAndPascalCase()
		{
			foreach (string alert in new[]
			{
				"handshake_failure", "bad_certificate", "unsupported_certificate",
				"certificate_revoked", "certificate_expired", "certificate_unknown",
				"unknown_ca", "access_denied", "certificate_required",
				"HandshakeFailure", "BadCertificate", "CertificateRequired"
			})
			{
				Assert.IsTrue(Connection.IsRejectionAlertName(alert), alert);
			}

			Assert.IsFalse(Connection.IsRejectionAlertName("bad_record_mac"));
			Assert.IsFalse(Connection.IsRejectionAlertName("internal_error"));
			Assert.IsFalse(Connection.IsRejectionAlertName("BadRecordMac"));
		}

		[TestMethod]
		public void TlsFirstReadFailureOmitsInDoubtForRejectionAlerts()
		{
			foreach (string alert in new[]
			{
				"handshake_failure", "bad_certificate", "certificate_required", "unknown_ca"
			})
			{
				AuthenticationException opensslStyle = new("Received fatal alert: " + alert);
				AuthenticationException prefixed = new(
					"(certificate_unknown) Received fatal alert: " + alert);
				AuthenticationException dotnet = new(
					"Authentication failed because the remote party sent a TLS alert: " +
					ToPascalCase(alert));

				Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(true, false, opensslStyle), alert);
				Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(true, false, prefixed), alert);
				Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(true, false, dotnet), alert);
				Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(
					true, false, new IOException("wrap", opensslStyle)), alert);
				Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(
					true, false, new AerospikeException.Connection(opensslStyle)), alert);
			}

			// Windows SslStream shape from a rejecting peer (SEC_E_UNTRUSTED_ROOT).
			Win32Exception untrusted = new(unchecked((int)0x80090325));
			IOException decryptFailed = new("The decryption operation failed, see inner exception.", untrusted);

			Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(true, false, decryptFailed));
			Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(
				true, false, new AerospikeException.Connection(decryptFailed)));
			Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(
				true, false, new AuthenticationException(
					"The remote certificate was rejected by the provided RemoteCertificateValidationCallback.")));
		}

		[TestMethod]
		public void TlsFirstReadFailureKeepsInDoubtForNonRejectionOrAfterResponse()
		{
			SocketException reset = new((int)SocketError.ConnectionReset);
			SocketException timedOut = new((int)SocketError.TimedOut);
			IOException timedOutIo = new("receive timed out", timedOut);
			ObjectDisposedException disposed = new("socket");
			AuthenticationException badMac = new("Received fatal alert: bad_record_mac");
			AuthenticationException internalError = new("Received fatal alert: internal_error");
			IOException tagMismatch = new("Tag mismatch");

			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, true,
				new AuthenticationException("Received fatal alert: bad_certificate")));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(false, false,
				new AuthenticationException("Received fatal alert: bad_certificate")));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, reset));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, timedOut));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, timedOutIo));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(
				true, false, new AerospikeException.Timeout(new Policy(), true)));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, disposed));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(
				true, false, new AerospikeException(disposed)));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, badMac));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, internalError));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, tagMismatch));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, new EndOfStreamException()));
		}

		[TestMethod]
		public void SetInDoubtStillMarksWriteAfterSend()
		{
			AerospikeException ae = new AerospikeException.Connection("reset");
			ae.SetInDoubt(true, 1);

			Assert.IsTrue(ae.InDoubt);
		}

		[TestMethod]
		public void SetInDoubtClearWhenSendCounterRewound()
		{
			AerospikeException ae = new AerospikeException.Connection("tls alert");
			ae.SetInDoubt(true, 0);

			Assert.IsFalse(ae.InDoubt);
		}

		private static string ToPascalCase(string snake)
		{
			string[] parts = snake.Split('_');
			for (int i = 0; i < parts.Length; i++)
			{
				parts[i] = char.ToUpperInvariant(parts[i][0]) + parts[i].Substring(1);
			}
			return string.Concat(parts);
		}
	}
}
