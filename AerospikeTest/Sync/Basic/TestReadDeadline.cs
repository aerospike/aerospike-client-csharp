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
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Aerospike.Client;

namespace Aerospike.Test
{
	/// <summary>
	/// Sync command response reads are bounded by totalTimeout when the server response
	/// trickles in slower than the socket timeout would ever detect.
	/// </summary>
	[TestClass]
	public class TestReadDeadline : TestSync
	{
		private const string BinName = "rdbin";
		private const int KeyCount = 4;
		private const int TotalTimeoutMs = 500;
		private const int MaxElapsedMs = 2000;

		private static SlowProxy proxy;
		private static AerospikeClient proxyClient;
		private static Key[] keys;

		[ClassInitialize]
		public static void Prepare(TestContext testContext)
		{
			proxyClient = SlowProxy.Connect(out proxy);

			if (proxyClient == null)
			{
				return;
			}

			string value = new string('x', 64);
			keys = new Key[KeyCount];

			for (int i = 0; i < KeyCount; i++)
			{
				keys[i] = new Key(SuiteHelpers.ns, SuiteHelpers.set, "readdeadline" + i);
				client.Put(null, keys[i], new Bin(BinName, value));
			}
		}

		[ClassCleanup]
		public static void Cleanup()
		{
			SlowProxy.Close(proxy, proxyClient);

			if (keys != null)
			{
				foreach (Key key in keys)
				{
					client.Delete(null, key);
				}
			}
		}

		[TestInitialize]
		public void Arm()
		{
			SlowProxy.SkipIfUnavailable(proxyClient);
			proxy.Arm(proxyClient, keys[0]);
		}

		[TestCleanup]
		public void Disarm()
		{
			if (proxy != null)
			{
				proxy.armed = false;
			}
		}

		[TestMethod]
		public void GetTimesOut()
		{
			Policy policy = new(proxyClient.ReadPolicyDefault)
			{
				totalTimeout = TotalTimeoutMs
			};

			Stopwatch sw = Stopwatch.StartNew();

			try
			{
				Record rec = proxyClient.Get(policy, keys[0]);
				Assert.Fail("Expected timeout. Received " + rec + " after " + sw.ElapsedMilliseconds + " ms");
			}
			catch (AerospikeException.Timeout)
			{
				AssertElapsed(sw);
			}
		}

		[TestMethod]
		public void BatchGetTimesOut()
		{
			BatchPolicy policy = new(proxyClient.BatchPolicyDefault)
			{
				totalTimeout = TotalTimeoutMs
			};

			Stopwatch sw = Stopwatch.StartNew();

			try
			{
				Record[] recs = proxyClient.Get(policy, keys);
				Assert.Fail("Expected timeout. Received " + recs.Length + " records after " + sw.ElapsedMilliseconds + " ms");
			}
			catch (AerospikeException.BatchRecords br)
			{
				AssertElapsed(sw);
				AssertTimeoutCause(br);
			}
		}

		[TestMethod]
		public void BatchWriteTimesOutInDoubt()
		{
			BatchPolicy policy = new(proxyClient.BatchParentPolicyWriteDefault)
			{
				totalTimeout = TotalTimeoutMs
			};

			Stopwatch sw = Stopwatch.StartNew();

			try
			{
				proxyClient.Operate(policy, null, keys, Operation.Put(new Bin(BinName, "written")));
				Assert.Fail("Expected timeout after " + sw.ElapsedMilliseconds + " ms");
			}
			catch (AerospikeException.BatchRecordArray bra)
			{
				AssertElapsed(sw);
				AssertTimeoutCause(bra);
				Assert.AreEqual(KeyCount, bra.records.Length);

				foreach (BatchRecord br in bra.records)
				{
					Assert.IsTrue(br.inDoubt, "Record not in doubt: " + br);
				}
			}
		}

		private static void AssertTimeoutCause(AerospikeException ae)
		{
			Assert.IsInstanceOfType(ae.InnerException, typeof(AerospikeException.Timeout),
				"Unexpected cause: " + ae.InnerException);
		}

		internal static void AssertElapsed(Stopwatch sw)
		{
			Assert.IsTrue(sw.ElapsedMilliseconds < MaxElapsedMs, "Timeout took " + sw.ElapsedMilliseconds + " ms");
		}
	}

	/// <summary>
	/// TCP proxy to one server. When armed, record responses (proto type 3 and 4) are forwarded
	/// one byte at a time. Info and admin frames are always forwarded at full speed so cluster
	/// tending is unaffected.
	/// </summary>
	internal sealed class SlowProxy : IDisposable
	{
		// Slow enough that unbounded reads outlast totalTimeout, fast enough that they still finish.
		private const int ByteDelayMs = 20;
		private const int MsgType = 3;
		private const int MsgTypeCompressed = 4;

		private readonly TcpListener listener;
		private readonly IPEndPoint target;
		internal volatile bool armed;

		/// <summary>
		/// Start a proxy to the first test host and connect a client through it. Returns null
		/// (with <paramref name="proxy"/> closed) when the environment cannot route every node
		/// through the proxy: TLS, or a cluster whose peers would bypass it.
		/// </summary>
		internal static AerospikeClient Connect(out SlowProxy proxy)
		{
			proxy = null;

			if (SuiteHelpers.tlsPolicy != null)
			{
				return null;
			}

			// Connect the proxy to the address the suite client already resolved, so a slow
			// fallback from another address family cannot eat into a test's totalTimeout.
			Node[] nodes = SuiteHelpers.client.Nodes;

			if (nodes.Length != 1)
			{
				return null;
			}

			proxy = new SlowProxy(nodes[0].NodeAddress);

			ClientPolicy policy = new()
			{
				clusterName = SuiteHelpers.clusterName,
				authMode = SuiteHelpers.authMode,
				timeout = SuiteHelpers.timeout
			};

			if (!string.IsNullOrEmpty(SuiteHelpers.user))
			{
				policy.user = SuiteHelpers.user;
				policy.password = SuiteHelpers.password;
			}

			AerospikeClient proxyClient = new(policy, new Host("127.0.0.1", proxy.Port));

			foreach (Node node in proxyClient.Nodes)
			{
				if (node.Host.port != proxy.Port)
				{
					// Cluster must be a single node reachable only through the seed.
					Close(proxy, proxyClient);
					proxy = null;
					return null;
				}
			}
			return proxyClient;
		}

		/// <summary>
		/// Pool a connection, then start slowing record responses. A timed-out command closes
		/// its connection, so without this the next test would open (and, with security
		/// enabled, log in on) a new connection inside its totalTimeout window and time out
		/// before the command is sent.
		/// </summary>
		internal void Arm(AerospikeClient proxyClient, Key key)
		{
			armed = false;
			proxyClient.Exists(null, key);
			armed = true;
		}

		internal static void SkipIfUnavailable(AerospikeClient proxyClient)
		{
			if (proxyClient == null)
			{
				Assert.Inconclusive("Slow proxy needs a single-node cluster without TLS.");
			}
		}

		internal static void Close(SlowProxy proxy, AerospikeClient proxyClient)
		{
			if (proxy != null)
			{
				proxy.armed = false;
			}

			proxyClient?.Close();
			proxy?.Dispose();
		}

		private SlowProxy(IPEndPoint target)
		{
			this.target = target;
			listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start(50);
			Start(AcceptLoop);
		}

		internal int Port => ((IPEndPoint)listener.LocalEndpoint).Port;

		public void Dispose()
		{
			try
			{
				listener.Stop();
			}
			catch (Exception)
			{
			}
		}

		private void AcceptLoop()
		{
			while (true)
			{
				Socket clientSide;

				try
				{
					clientSide = listener.AcceptSocket();
				}
				catch (Exception)
				{
					// Listener stopped.
					return;
				}

				try
				{
					Socket serverSide = new(target.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
					{
						NoDelay = true
					};
					serverSide.Connect(target);
					clientSide.NoDelay = true;
					Start(() => CopyRequests(clientSide, serverSide));
					Start(() => CopyResponses(serverSide, clientSide));
				}
				catch (Exception)
				{
					// Target unreachable.
					CloseQuietly(clientSide);
				}
			}
		}

		private static void Start(ThreadStart start)
		{
			new Thread(start) { IsBackground = true, Name = "slow-proxy" }.Start();
		}

		private static void CopyRequests(Socket from, Socket to)
		{
			byte[] buf = new byte[8192];

			try
			{
				int n;

				while ((n = from.Receive(buf)) > 0)
				{
					to.Send(buf, 0, n, SocketFlags.None);
				}
			}
			catch (Exception)
			{
			}
			finally
			{
				CloseQuietly(from);
				CloseQuietly(to);
			}
		}

		private void CopyResponses(Socket from, Socket to)
		{
			byte[] header = new byte[8];

			try
			{
				while (ReceiveFully(from, header, 8))
				{
					int type = header[1];
					long size = 0;

					for (int i = 2; i < 8; i++)
					{
						size = (size << 8) | header[i];
					}

					byte[] body = new byte[size];

					if (!ReceiveFully(from, body, body.Length))
					{
						break;
					}

					if (armed && (type == MsgType || type == MsgTypeCompressed))
					{
						SendSlowly(to, header);
						SendSlowly(to, body);
					}
					else
					{
						to.Send(header);
						to.Send(body);
					}
				}
			}
			catch (Exception)
			{
			}
			finally
			{
				CloseQuietly(from);
				CloseQuietly(to);
			}
		}

		private static void SendSlowly(Socket to, byte[] bytes)
		{
			for (int i = 0; i < bytes.Length; i++)
			{
				to.Send(bytes, i, 1, SocketFlags.None);
				Thread.Sleep(ByteDelayMs);
			}
		}

		private static bool ReceiveFully(Socket from, byte[] buf, int length)
		{
			int pos = 0;

			while (pos < length)
			{
				int n = from.Receive(buf, pos, length - pos, SocketFlags.None);

				if (n <= 0)
				{
					return false;
				}
				pos += n;
			}
			return true;
		}

		private static void CloseQuietly(Socket s)
		{
			try
			{
				s.Close();
			}
			catch (Exception)
			{
			}
		}
	}
}
