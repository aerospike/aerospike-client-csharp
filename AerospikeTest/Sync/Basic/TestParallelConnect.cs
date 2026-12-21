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
using System.Threading;
using Aerospike.Client;

namespace Aerospike.Test
{
	/// <summary>
	/// Multi-address connect staggers TCP handshakes (FR-49) and returns the first completed address
	/// so one hung address does not cost a full connect timeout.
	/// </summary>
	[TestClass]
	public class TestParallelConnect
	{
		private const long MarginMs = 250;

		[TestMethod]
		public void SeedStaggerDelayMatchesFr49Formula()
		{
			Assert.AreEqual(0, NodeValidator.SeedStaggerDelay(1000, 1));
			Assert.AreEqual(1500, NodeValidator.SeedStaggerDelay(3000, 2));
			Assert.AreEqual(100, NodeValidator.SeedStaggerDelay(150, 2));
			Assert.AreEqual(200, NodeValidator.SeedStaggerDelay(800, 4));
			Assert.AreEqual(1666, NodeValidator.SeedStaggerDelay(5000, 3));
			Assert.AreEqual(250, NodeValidator.SeedStaggerDelay(0, 2));
			Assert.AreEqual(250, NodeValidator.SeedStaggerDelay(-1, 4));
		}

		[TestMethod]
		public void PeerStaggerDelayMatchesFr49Formula()
		{
			Assert.AreEqual(0, NodeValidator.PeerStaggerDelay(1000, 1000, 1));
			Assert.AreEqual(250, NodeValidator.PeerStaggerDelay(3000, 3000, 2));
			Assert.AreEqual(100, NodeValidator.PeerStaggerDelay(150, 1000, 2));
			Assert.AreEqual(200, NodeValidator.PeerStaggerDelay(800, 800, 4));
			Assert.AreEqual(250, NodeValidator.PeerStaggerDelay(5000, 5000, 3));
			// Peer budget is min(connectTimeout, tendInterval) when connectTimeout > 0.
			Assert.AreEqual(250, NodeValidator.PeerStaggerDelay(10000, 1000, 2));
			Assert.AreEqual(100, NodeValidator.PeerStaggerDelay(10000, 200, 2));
			// When connectTimeout is unset, budget is the tend interval.
			Assert.AreEqual(250, NodeValidator.PeerStaggerDelay(0, 1000, 2));
			Assert.AreEqual(100, NodeValidator.PeerStaggerDelay(0, 150, 2));
		}

		[TestMethod]
		public void HungAddressDelaysNextByStagger()
		{
			IPAddress serving = IPAddress.Loopback;
			IPAddress hung = IPAddress.Parse("192.0.2.1");
			TcpListener listener = new TcpListener(serving, 0);
			listener.Start();
			int port = ((IPEndPoint)listener.LocalEndpoint).Port;
			int budgetMs = 3000;
			int stagger = NodeValidator.PeerStaggerDelay(budgetMs, budgetMs, 2);

			try
			{
				Stopwatch acceptWatch = Stopwatch.StartNew();
				long acceptedAt = -1;
				Task accept = listener.AcceptTcpClientAsync().ContinueWith(t =>
				{
					acceptedAt = acceptWatch.ElapsedMilliseconds;

					try
					{
						t.Result.Close();
					}
					catch
					{
					}
				});

				Stopwatch sw = Stopwatch.StartNew();
				IPAddress[] connected = NodeValidator.ConnectAll(budgetMs, port, null, new[] { hung, serving });
				long elapsed = sw.ElapsedMilliseconds;

				Assert.IsTrue(accept.Wait(2000));
				Assert.IsTrue(acceptedAt >= stagger && acceptedAt < stagger + MarginMs,
					"second address accepted at " + acceptedAt + "ms");
				Assert.IsTrue(elapsed < stagger + 250 + MarginMs, "ConnectAll took " + elapsed + "ms");
				CollectionAssert.Contains(connected, serving);
				Assert.IsFalse(connected.Contains(hung));
			}
			finally
			{
				listener.Stop();
			}
		}

		/// <summary>
		/// The connect start of the winner is the time its own connect began. It does not
		/// include the stagger wait that came before it.
		/// </summary>
		[TestMethod]
		public void TryConnectFirstReturnsWinnerConnectStart()
		{
			IPAddress serving = IPAddress.Loopback;
			IPAddress hung = IPAddress.Parse("192.0.2.1");
			TcpListener listener = new TcpListener(serving, 0);
			listener.Start();
			int port = ((IPEndPoint)listener.LocalEndpoint).Port;
			int budgetMs = 3000;
			int stagger = NodeValidator.PeerStaggerDelay(budgetMs, budgetMs, 2);

			try
			{
				Task accept = listener.AcceptTcpClientAsync().ContinueWith(t =>
				{
					try
					{
						t.Result.Close();
					}
					catch
					{
					}
				});

				IMetricsClock clock = SystemMetricsClock.Instance;
				Host host = new Host("127.0.0.1", port);
				List<IPAddress> addresses = new List<IPAddress> { hung, serving };
				long callStart = clock.GetTimestamp();
				Assert.IsTrue(NodeValidator.TryConnectFirst(host, addresses, budgetMs, stagger, 0,
					out IPAddress winner, out Socket socket, out long connectStart));
				long now = clock.GetTimestamp();
				socket.Dispose();

				Assert.AreEqual(serving, winner);
				Assert.IsTrue(accept.Wait(2000));
				long staggerTicks = (long)(stagger * (Stopwatch.Frequency / 1000.0));
				Assert.IsTrue(connectStart - callStart >= staggerTicks * 0.9,
					"connect start was " + (connectStart - callStart) + " ticks after the call start");
				Assert.IsTrue(connectStart <= now);
			}
			finally
			{
				listener.Stop();
			}
		}

		[TestMethod]
		public void EveryAddressHungFailsWithinBound()
		{
			IPAddress first = IPAddress.Parse("192.0.2.1");
			IPAddress second = IPAddress.Parse("192.0.2.2");
			int port = FreePort();
			int boundMs = 250;

			Stopwatch sw = Stopwatch.StartNew();

			try
			{
				NodeValidator.ConnectAll(boundMs, port, null, new[] { first, second });
				Assert.Fail("ConnectAll succeeded");
			}
			catch (AerospikeException.Connection e)
			{
				long elapsed = sw.ElapsedMilliseconds;
				Assert.IsTrue(elapsed < boundMs + MarginMs, "ConnectAll took " + elapsed + "ms: " + e.Message);
				Assert.IsTrue(e.Message.Contains("within " + boundMs + "ms"), e.Message);
			}
		}

		/// <summary>
		/// FR-49: the staggered-connect winner is kept open so validation can reuse it (one TCP
		/// accept for a host that answers on the first try).
		/// </summary>
		[TestMethod]
		public void TryConnectFirstReturnsOpenWinnerSocket()
		{
			TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			int port = ((IPEndPoint)listener.LocalEndpoint).Port;
			int accepts = 0;
			Task accept = listener.AcceptSocketAsync().ContinueWith(t =>
			{
				Interlocked.Increment(ref accepts);

				try
				{
					if (t.Status == TaskStatus.RanToCompletion)
					{
						t.Result.Dispose();
					}
				}
				catch
				{
				}
			});

			try
			{
				Host host = new Host("127.0.0.1", port);
				List<IPAddress> addresses = new List<IPAddress> { IPAddress.Loopback };
				Assert.IsTrue(NodeValidator.TryConnectFirst(host, addresses, 1000, 0, 0,
					out IPAddress winner, out Socket socket, out long connectStart));
				Assert.AreNotEqual(0L, connectStart);
				Assert.AreEqual(IPAddress.Loopback, winner);
				Assert.IsNotNull(socket);
				Assert.IsTrue(socket.Connected);
				Assert.IsTrue(accept.Wait(2000));
				Assert.AreEqual(1, accepts);
				socket.Dispose();
			}
			finally
			{
				listener.Stop();
			}
		}

		/// <summary>
		/// A failed staggered connect counts once as a connection-open failure. The winner and the
		/// address that was never tried do not count.
		/// </summary>
		[TestMethod]
		public void TryConnectFirstCountsFailedAddressAsOpenFailure()
		{
			if (!Socket.OSSupportsIPv6)
			{
				Assert.Inconclusive("IPv6 not available");
				return;
			}

			TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			int port = ((IPEndPoint)listener.LocalEndpoint).Port;
			Task accept = AcceptAndClose(listener);

			ClientPolicy policy = new ClientPolicy
			{
				failIfNotConnected = false,
				timeout = 1000,
				tendInterval = 5000
			};

			// Keep a YAML config left by another test out of this client.
			string previousConfigUrl = Environment.GetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL");
			Environment.SetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL", null);

			try
			{
				using (AerospikeClient client = new AerospikeClient(policy, new Host("127.0.0.1", 1)))
				{
					client.EnableMetrics(new MetricsPolicy
					{
						Exporter = MetricsExporterMode.None,
						OperationalEnabled = true,
						Sampler = MetricsSampler.FromProbability(1)
					});

					long before = client.GetMetricsSnapshot().Cluster.Validation.OpenFailures;

					// Nothing listens on the IPv6 loopback port, so the first address fails fast. The stagger gives that failure time to complete.
					Host host = new Host("localhost", port);
					List<IPAddress> addresses = new List<IPAddress> { IPAddress.IPv6Loopback, IPAddress.Loopback };
					Assert.IsTrue(NodeValidator.TryConnectFirst(client.Cluster, host, addresses, 1000, 200, 0,
						out IPAddress winner, out Socket socket, out _));
					socket.Dispose();

					Assert.AreEqual(IPAddress.Loopback, winner);
					long after = client.GetMetricsSnapshot().Cluster.Validation.OpenFailures;
					Assert.AreEqual(1L, after - before);
				}
			}
			finally
			{
				Environment.SetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL", previousConfigUrl);
				listener.Stop();
			}
		}

		/// <summary>
		/// U-17: a first address that answers costs one TCP connect when the winner is reused (stub
		/// node sees a single accept for validate).
		/// </summary>
		[TestMethod]
		public void ValidateNodeReusesFirstConnect()
		{
			using (StubInfoNode stub = new StubInfoNode("BB9000000000000"))
			{
				string service = "127.0.0.1:" + stub.Port;
				stub.Values["service-clear-std"] = service;
				stub.Values["service-clear-alt"] = service;
				stub.Values["peers-clear-std"] = "1,3000,[]";
				stub.Values["peers-clear-alt"] = "1,3000,[]";

				ClientPolicy policy = new ClientPolicy
				{
					failIfNotConnected = false,
					timeout = 1000,
					tendInterval = 1000
				};

				using (AerospikeClient client = new AerospikeClient(policy, new Host("127.0.0.1", 1)))
				{
					NodeValidator nv = new NodeValidator();
					nv.ValidateNode(client.Cluster, new Host("localhost", stub.Port));
					Assert.AreEqual("BB9000000000000", nv.name);
				}

				// localhost often resolves to IPv4 and IPv6; only the winner should be validated, so
				// the stub sees one completed info session (node command) rather than two full
				// validates. At least one accept must have completed.
				Assert.IsTrue(stub.Commands().Contains("node"), string.Join(",", stub.Commands()));
				int nodeCommands = stub.Commands().FindAll(c => c.Equals("node")).Count;
				Assert.AreEqual(1, nodeCommands, "expected one validate, got " + nodeCommands +
					": " + string.Join(",", stub.Commands()));
			}
		}

		[TestMethod]
		public void PreferredAddressIsTriedFirstInResultOrder()
		{
			IPAddress first = IPAddress.Loopback;
			IPAddress second = IPAddress.IPv6Loopback;
			TcpListener v4 = new TcpListener(first, 0);
			v4.Start();
			int port = ((IPEndPoint)v4.LocalEndpoint).Port;
			TcpListener v6 = null;

			try
			{
				try
				{
					v6 = new TcpListener(second, port);
					v6.Start();
				}
				catch
				{
					Assert.Inconclusive("IPv6 loopback not available");
					return;
				}

				Task accept4 = AcceptAndClose(v4);
				Task accept6 = AcceptAndClose(v6);

				IPAddress[] connected = NodeValidator.ConnectAll(1000, port, second, new[] { first, second });
				Assert.AreEqual(second, connected[0]);
				Assert.IsTrue(accept4.Wait(2000) || accept6.Wait(1));
			}
			finally
			{
				v4.Stop();
				v6?.Stop();
			}
		}

		private static Task AcceptAndClose(TcpListener listener)
		{
			return listener.AcceptTcpClientAsync().ContinueWith(t =>
			{
				try
				{
					if (t.Status == TaskStatus.RanToCompletion)
					{
						t.Result.Close();
					}
				}
				catch
				{
				}
			});
		}

		private static int FreePort()
		{
			TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			int port = ((IPEndPoint)listener.LocalEndpoint).Port;
			listener.Stop();
			return port;
		}
	}
}
