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
using Aerospike.Client;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;

namespace Aerospike.Test
{
	/// <summary>
	/// Loopback server for one scripted node. It answers the info requests of the node
	/// validator and answers each record or batch request from a script of result codes.
	/// Every answer is one message that ends with a header-only row with the last-message flag
	/// set, so a batch command reads it as the end of its response. The rows before it are
	/// empty rows of the batch indexes in <see cref="ResponseRows"/>. A request after the end
	/// of the script gets result code 0. It is not a general Aerospike test server.
	/// </summary>
	internal sealed class MetricsRecordTestServer : IDisposable
	{
		internal const string ClusterName = "metrics-expected-cluster";

		private const ulong InfoHeader = (2UL << 56) | (1UL << 48);
		private const ulong LengthMask = 0xFFFFFFFFFFFFUL;
		private const int MessageType = 3;
		private const int MessageHeaderLength = 22;
		private const byte LastMessageFlag = 1;

		private readonly TcpListener listener;
		private readonly Thread acceptThread;
		private readonly IReadOnlyDictionary<string, string> info;
		private readonly object sync = new();
		private readonly List<TcpClient> clients = new();
		private readonly List<Thread> handlers = new();
		private readonly int[] script;
		private int recordRequests;
		private bool disposed;

		/// <param name="nodeName">The node name that the info answer returns.</param>
		/// <param name="script">The result code of each record request, in order.</param>
		internal MetricsRecordTestServer(string nodeName, params int[] script)
		{
			this.script = script;
			info = new Dictionary<string, string>(StringComparer.Ordinal)
			{
				["node"] = nodeName,
				["partition-generation"] = "1",
				// A build below 8.1 keeps the validator from sending a user agent.
				["build"] = "7.0.0.0",
				["cluster-name"] = ClusterName
			};
			NodeName = nodeName;
			listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			Port = ((IPEndPoint)listener.LocalEndpoint).Port;
			acceptThread = new Thread(AcceptLoop)
			{
				IsBackground = true,
				Name = "metrics-record-test-server"
			};
			acceptThread.Start();
		}

		internal string NodeName { get; }

		internal int Port { get; }

		internal int RecordRequests => Volatile.Read(ref recordRequests);

		/// <summary>
		/// Runs before each record answer, with the number of the request (1 for the first).
		/// Set it before the first request.
		/// </summary>
		internal Action<int> OnRecordRequest { get; set; }

		/// <summary>
		/// The batch indexes of the empty rows that the answer to a record request carries before
		/// its end message, given the number of the request (1 for the first). A null result
		/// means no rows. Set it before the first request.
		/// </summary>
		internal Func<int, int[]> ResponseRows { get; set; }

		/// <summary>
		/// A client that has the given servers as its nodes. Replica n of every partition of
		/// the namespaces is the node of server n. The tend thread is stopped.
		/// </summary>
		internal static AerospikeClient CreateClient(
			string[] namespaces,
			params MetricsRecordTestServer[] servers)
		{
			ClientPolicy policy = CreatePolicy(new ClientPolicy());
			AerospikeClient created = new(policy, SeedHost(servers[0]));
			StopTend(created.Cluster);
			AddNodes(created.Cluster, servers);
			Prepare(created.Cluster, namespaces, servers);
			return created;
		}

		/// <summary>The async form of <see cref="CreateClient"/>.</summary>
		internal static AsyncClient CreateAsyncClient(
			string[] namespaces,
			params MetricsRecordTestServer[] servers)
		{
			AsyncClientPolicy policy = CreatePolicy(new AsyncClientPolicy());
			AsyncClient created = new(policy, SeedHost(servers[0]));
			StopTend(created.Cluster);
			Prepare(created.Cluster, namespaces, servers);
			return created;
		}

		/// <summary>
		/// A policy that records every call and every attempt, with fine latency buckets (limits
		/// of 1, 2, 4, 8, 16, 32 and 64 ms), so a 30 ms sample and a 60 ms sample differ.
		/// </summary>
		internal static MetricsPolicy CreateMetricsPolicy(double sampleProbability)
		{
			return new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				LatencyColumns = 8,
				LatencyShift = 1,
				Sampler = MetricsSampler.FromProbability(sampleProbability)
			};
		}

		/// <summary>
		/// Replace the store of the cluster with one that uses the clock. Metrics must be on.
		/// </summary>
		internal static MetricsStore InstallStore(
			Cluster cluster,
			MetricsPolicy policy,
			IMetricsClock clock)
		{
			MetricsManager manager = (MetricsManager)typeof(Cluster)
				.GetField("metricsManager", BindingFlags.Instance | BindingFlags.NonPublic)
				.GetValue(cluster);
			MetricsStore store = new(policy, clock);
			manager.Store = store;
			return store;
		}

		private static T CreatePolicy<T>(T policy) where T : ClientPolicy
		{
			policy.clusterName = ClusterName;
			policy.failIfNotConnected = false;
			policy.tendInterval = 5_000;
			policy.timeout = 5_000;
			return policy;
		}

		private static Host SeedHost(MetricsRecordTestServer server)
		{
			return new Host("127.0.0.1", server.Port);
		}

		private static void StopTend(Cluster cluster)
		{
			MetricsTestState.StopTend(cluster);
		}

		/// <summary>
		/// The seed gives one node. Add a node for every other server, as the tend would after
		/// a peers answer.
		/// </summary>
		private static void AddNodes(Cluster cluster, MetricsRecordTestServer[] servers)
		{
			Node seed = cluster.Nodes[0];
			Dictionary<string, Node> added = new();

			foreach (MetricsRecordTestServer server in servers.Where(item => item.NodeName != seed.Name))
			{
				added[server.NodeName] = new Node(
					cluster,
					new NodeValidator
					{
						name = server.NodeName,
						primaryHost = SeedHost(server),
						primaryAddress = new IPEndPoint(IPAddress.Loopback, server.Port),
						serverVersion = seed.serverVersion
					});
			}

			typeof(Cluster).GetMethod(
				"AddNodes",
				BindingFlags.Instance | BindingFlags.NonPublic,
				[typeof(Dictionary<string, Node>)]).Invoke(cluster, [added]);
		}

		private static void Prepare(
			Cluster cluster,
			string[] namespaces,
			MetricsRecordTestServer[] servers)
		{
			Assert.AreEqual(servers.Length, cluster.Nodes.Length);

			Dictionary<string, Partitions> map = new();

			foreach (string ns in namespaces)
			{
				Partitions partitions = new(Node.PARTITIONS, servers.Length, false);

				for (int replica = 0; replica < servers.Length; replica++)
				{
					Node node = cluster.Nodes.Single(item => item.Name == servers[replica].NodeName);

					for (int i = 0; i < Node.PARTITIONS; i++)
					{
						partitions.replicas[replica][i] = node;
					}
				}
				map[ns] = partitions;
			}
			cluster.partitionMap = map;
		}

		private void AcceptLoop()
		{
			while (true)
			{
				TcpClient client;

				try
				{
					client = listener.AcceptTcpClient();
				}
				catch (SocketException)
				{
					return;
				}
				catch (ObjectDisposedException)
				{
					return;
				}
				catch (InvalidOperationException)
				{
					// Dispose stopped the listener before this accept call.
					return;
				}

				Thread handler = new(() => Serve(client))
				{
					IsBackground = true,
					Name = "metrics-record-test-connection"
				};

				lock (sync)
				{
					if (disposed)
					{
						client.Close();
						return;
					}
					clients.Add(client);
					handlers.Add(handler);
				}
				handler.Start();
			}
		}

		private void Serve(TcpClient client)
		{
			try
			{
				client.ReceiveTimeout = 30_000;
				client.SendTimeout = 30_000;
				NetworkStream stream = client.GetStream();
				byte[] header = new byte[8];

				while (ReadFully(stream, header))
				{
					ulong size = BinaryPrimitives.ReadUInt64BigEndian(header);
					byte[] payload = new byte[(int)(size & LengthMask)];

					if (!ReadFully(stream, payload))
					{
						return;
					}

					if ((int)((size >> 48) & 0xFF) == MessageType)
					{
						WriteRecordAnswer(stream);
						continue;
					}

					WriteInfoAnswer(stream, Encoding.UTF8.GetString(payload));
				}
			}
			catch (IOException)
			{
			}
			catch (ObjectDisposedException)
			{
			}
			finally
			{
				client.Close();
			}
		}

		private void WriteRecordAnswer(NetworkStream stream)
		{
			int request = Interlocked.Increment(ref recordRequests);
			OnRecordRequest?.Invoke(request);
			int resultCode = request <= script.Length ? script[request - 1] : 0;
			int[] rows = ResponseRows?.Invoke(request) ?? [];
			byte[] answer = new byte[8 + (rows.Length + 1) * MessageHeaderLength];
			BinaryPrimitives.WriteUInt64BigEndian(
				answer,
				(2UL << 56) | ((ulong)MessageType << 48) |
				(uint)((rows.Length + 1) * MessageHeaderLength));

			for (int i = 0; i < rows.Length; i++)
			{
				int row = 8 + i * MessageHeaderLength;
				answer[row] = MessageHeaderLength;
				BinaryPrimitives.WriteInt32BigEndian(answer.AsSpan(row + 14, 4), rows[i]);
			}

			int end = 8 + rows.Length * MessageHeaderLength;
			answer[end] = MessageHeaderLength;
			answer[end + 3] = LastMessageFlag;
			answer[end + 5] = (byte)resultCode;
			stream.Write(answer, 0, answer.Length);
		}

		private void WriteInfoAnswer(NetworkStream stream, string request)
		{
			StringBuilder response = new();

			foreach (string command in request.Split('\n', StringSplitOptions.RemoveEmptyEntries))
			{
				response.Append(command);

				if (info.TryGetValue(command, out string value))
				{
					response.Append('\t').Append(value);
				}
				response.Append('\n');
			}

			byte[] body = Encoding.UTF8.GetBytes(response.ToString());
			byte[] frame = new byte[8 + body.Length];
			BinaryPrimitives.WriteUInt64BigEndian(frame, InfoHeader | (uint)body.Length);
			body.CopyTo(frame, 8);
			stream.Write(frame, 0, frame.Length);
		}

		private static bool ReadFully(NetworkStream stream, byte[] buffer)
		{
			int offset = 0;

			while (offset < buffer.Length)
			{
				int count = stream.Read(buffer, offset, buffer.Length - offset);

				if (count == 0)
				{
					return false;
				}
				offset += count;
			}
			return true;
		}

		public void Dispose()
		{
			TcpClient[] open;
			Thread[] running;

			lock (sync)
			{
				if (disposed)
				{
					return;
				}
				disposed = true;
				open = clients.ToArray();
				running = handlers.ToArray();
			}

			listener.Stop();
			acceptThread.Join();

			foreach (TcpClient client in open)
			{
				client.Close();
			}
			foreach (Thread handler in running)
			{
				handler.Join();
			}
		}
	}

	/// <summary>
	/// A clock that moves only when the test moves it. It counts the timestamp reads.
	/// </summary>
	internal sealed class ScriptedMetricsClock : IMetricsClock
	{
		private long now = 1_000_000_000;
		private int timestampReads;

		internal int TimestampReads => Volatile.Read(ref timestampReads);

		internal void Advance(TimeSpan elapsed)
		{
			Interlocked.Add(ref now, elapsed.Ticks * 100);
		}

		public long GetTimestamp()
		{
			Interlocked.Increment(ref timestampReads);
			return Volatile.Read(ref now);
		}

		public long GetElapsedNanoseconds(long startTimestamp)
		{
			return Volatile.Read(ref now) - startTimestamp;
		}
	}

	/// <summary>
	/// Checks of the namespace latency series that the record test server tests share.
	/// </summary>
	internal static class MetricsRecordChecks
	{
		/// <summary>
		/// The series of the namespace on the node holds one sample, and the sample is in the
		/// bucket of the expected time and not in the bucket of the other time.
		/// </summary>
		internal static void AssertOneSample(
			MetricsStore store,
			Node node,
			string ns,
			Func<NamespaceLatencyMetricsSnapshot, LatencyHistogramSnapshot> series,
			int expectedMilliseconds,
			int otherMilliseconds)
		{
			long[] actual = series(
				MetricsTestState.FindNamespace(
					MetricsTestState.ReadNodes(store)[node.Name],
					ns).Latency).Buckets.ToArray();

			Assert.AreEqual(1L, actual.Sum(), ns);
			CollectionAssert.AreEqual(Buckets(store, expectedMilliseconds, actual.Length), actual, ns);
			CollectionAssert.AreNotEqual(Buckets(store, otherMilliseconds, actual.Length), actual, ns);
		}

		/// <summary>The node has no sample in the series of the namespace.</summary>
		internal static void AssertNoSample(
			MetricsStore store,
			Node node,
			string ns,
			Func<NamespaceLatencyMetricsSnapshot, LatencyHistogramSnapshot> series)
		{
			if (!MetricsTestState.ReadNodes(store).TryGetValue(node.Name, out NodeMetricsSnapshot view))
			{
				return;
			}

			NamespaceMetricsSnapshot row = view.Namespaces.SingleOrDefault(item => item.Name == ns);
			Assert.AreEqual(0L, row == null ? 0L : series(row.Latency).Buckets.Sum(), ns);
		}

		private static long[] Buckets(MetricsStore store, int milliseconds, int count)
		{
			LatencyBuckets expected = store.Settings.Shape.CreateBuckets();
			expected.AddNanoseconds(milliseconds * 1_000_000L);
			return Enumerable.Range(0, count).Select(i => expected.GetBucket(i)).ToArray();
		}
	}
}
