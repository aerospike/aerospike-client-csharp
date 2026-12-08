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
		public void TlsFirstReadFailureOmitsInDoubtBeforeAnyResponse()
		{
			SocketException reset = new((int)SocketError.ConnectionReset);
			IOException io = new("TLS alert", reset);

			Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(true, false, reset));
			Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(true, false, io));
			Assert.IsTrue(Connection.IsTlsFirstReadConnectionFailure(
				true, false, new AerospikeException.Connection(io)));
		}

		[TestMethod]
		public void TlsFirstReadFailureKeepsInDoubtAfterResponseOrTimeout()
		{
			SocketException reset = new((int)SocketError.ConnectionReset);
			SocketException timedOut = new((int)SocketError.TimedOut);
			IOException timedOutIo = new("receive timed out", timedOut);
			ObjectDisposedException disposed = new("socket");

			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, true, reset));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(false, false, reset));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, timedOut));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, timedOutIo));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(
				true, false, new AerospikeException.Timeout(new Policy(), true)));
			// Timeout thread disposed the socket; treat like timeout, not a TLS alert.
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(true, false, disposed));
			Assert.IsFalse(Connection.IsTlsFirstReadConnectionFailure(
				true, false, new AerospikeException(disposed)));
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
	}
}
