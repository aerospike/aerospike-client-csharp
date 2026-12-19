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
using System.Net;
using System.Net.Sockets;
using System.Reflection;

namespace Aerospike.Test
{
	/// <summary>
	/// Drives the real <see cref="AsyncCommand"/> state machine (CheckTimeout,
	/// Finish, OnError, OnSocketError, AlreadyCompleted and retry cloning) with
	/// controlled connections and callbacks. Timeouts are made due by installing
	/// active stopwatches against zero timeouts, so no test waits on wall-clock
	/// time. Metrics go to a private store per command so deltas are exact.
	/// </summary>
	[TestClass]
	public class TestAsyncMetricsRaces : TestAsync
	{
		private const int RaceIterations = 100;
		private const int SentBytes = 10;
		private const int ReceivedBytes = 20;

		[TestMethod]
		public void MetricsAsyncTotalTimeoutThenLateFinishCommitsTimeoutOnly()
		{
			using AsyncRaceHarness harness = new();
			AsyncRun run = harness.Start(0);
			run.Connection.DeliverResponse(ReceivedBytes);

			run.Command.ExpireTotalTimeout();
			Assert.IsFalse(run.Command.CheckTimeout());
			Assert.AreEqual(1, run.Outcome.Failures);
			run.Command.Succeed();

			Assert.AreEqual(0, run.Outcome.Successes);
			Assert.AreEqual(1, run.Outcome.Failures);
			Assert.IsInstanceOfType(
				run.Outcome.LastFailure,
				typeof(AerospikeException.Timeout));
			AttemptTotals totals = run.Read();
			Assert.AreEqual(1L, totals.Timeouts);
			Assert.AreEqual(1L, totals.ClientTimeouts);
			Assert.AreEqual(1L, totals.StoreClientTimeouts);
			Assert.AreEqual(1L, totals.NodeTimeouts);
			Assert.AreEqual(0L, totals.Latency);
			Assert.AreEqual(0L, totals.BytesIn);
			Assert.AreEqual(0L, totals.BytesOut);
			Assert.AreEqual(1, run.Connection.CloseCount);
			Assert.AreEqual(0, run.Connection.ResetCount);
		}

		[TestMethod]
		public void MetricsAsyncFinishThenTotalTimeoutCommitsSuccessOnly()
		{
			using AsyncRaceHarness harness = new();
			AsyncRun run = harness.Start(0);
			run.Connection.DeliverResponse(ReceivedBytes);

			run.Command.Succeed();
			run.Command.ExpireTotalTimeout();
			Assert.IsFalse(run.Command.CheckTimeout());

			Assert.AreEqual(1, run.Outcome.Successes);
			Assert.AreEqual(0, run.Outcome.Failures);
			AttemptTotals totals = run.Read();
			Assert.AreEqual(1L, totals.Latency);
			Assert.AreEqual(ReceivedBytes, totals.BytesIn);
			Assert.AreEqual(SentBytes, totals.BytesOut);
			Assert.AreEqual(0L, totals.Timeouts);
			Assert.AreEqual(0L, totals.NodeTimeouts);
			Assert.AreEqual(0, run.Connection.CloseCount);
			Assert.AreEqual(1, run.Connection.ResetCount);
		}

		[TestMethod]
		public void MetricsAsyncTotalTimeoutRacingFinishCommitsOneTerminal()
		{
			using AsyncRaceHarness harness = new();

			for (int i = 0; i < RaceIterations; i++)
			{
				AsyncRun run = harness.Start(0);
				run.Connection.DeliverResponse(ReceivedBytes);
				run.Command.ExpireTotalTimeout();

				RunConcurrently(
					() => run.Command.CheckTimeout(),
					run.Command.Succeed);

				Assert.AreEqual(
					1,
					run.Outcome.Successes + run.Outcome.Failures,
					$"Iteration {i} notified the user more than once.");
				AttemptTotals totals = run.Read();

				if (run.Outcome.Successes == 1)
				{
					Assert.AreEqual(1L, totals.Latency);
					Assert.AreEqual(ReceivedBytes, totals.BytesIn);
					Assert.AreEqual(SentBytes, totals.BytesOut);
					Assert.AreEqual(0L, totals.Timeouts);
					Assert.AreEqual(0L, totals.NodeTimeouts);
				}
				else
				{
					Assert.AreEqual(0L, totals.Latency);
					Assert.AreEqual(0L, totals.BytesIn);
					Assert.AreEqual(0L, totals.BytesOut);
					Assert.AreEqual(1L, totals.Timeouts);
					Assert.AreEqual(1L, totals.ClientTimeouts);
					Assert.AreEqual(1L, totals.NodeTimeouts);
				}
				Assert.AreEqual(
					1,
					run.Connection.CloseCount + run.Connection.ResetCount);
			}
		}

		[TestMethod]
		public void MetricsAsyncSocketTimeoutOwnsLateFinish()
		{
			using AsyncRaceHarness harness = new();
			AsyncRun run = harness.Start(0);
			run.Connection.DeliverResponse(ReceivedBytes);

			run.Command.ExpireSocketTimeout();
			Assert.IsFalse(run.Command.CheckTimeout());
			Assert.AreEqual(0, run.Outcome.Successes + run.Outcome.Failures);
			run.Command.Succeed();

			AssertSocketTimeoutFailure(run);
		}

		[TestMethod]
		public void MetricsAsyncSocketTimeoutOwnsLateSocketCallback()
		{
			using AsyncRaceHarness harness = new();
			AsyncRun run = harness.Start(0);
			run.Connection.DeliverResponse(ReceivedBytes);

			run.Command.ExpireSocketTimeout();
			Assert.IsFalse(run.Command.CheckTimeout());
			run.Command.OnSocketError(SocketError.OperationAborted);

			// The late socket callback adds one error. Node counters count events, not terminals.
			AssertSocketTimeoutFailure(run, 1);
		}

		[TestMethod]
		public void MetricsAsyncTotalTimeoutRacingOnErrorCommitsOneFailure()
		{
			using AsyncRaceHarness harness = new();

			for (int i = 0; i < RaceIterations; i++)
			{
				AsyncRun run = harness.Start(0);
				run.Command.ExpireTotalTimeout();

				RunConcurrently(
					() => run.Command.CheckTimeout(),
					() => run.Command.OnError(
						new AerospikeException(ResultCode.PARAMETER_ERROR)));

				AssertOneFailure(run, i);
			}
		}

		[TestMethod]
		public void MetricsAsyncSocketTimeoutRacingOnSocketErrorCommitsOneFailure()
		{
			using AsyncRaceHarness harness = new();

			for (int i = 0; i < RaceIterations; i++)
			{
				AsyncRun run = harness.Start(0);
				run.Command.ExpireSocketTimeout();

				RunConcurrently(
					() => run.Command.CheckTimeout(),
					() => run.Command.OnSocketError(SocketError.ConnectionReset));

				AssertOneFailure(run, i);
			}
		}

		[TestMethod]
		public void MetricsAsyncSocketTimeoutRetrySucceedsOnClone()
		{
			using AsyncRaceHarness harness = new();
			AsyncRun run = harness.Start(1, allowClone: true);
			ControlledAsyncConnection retryConnection = harness.PoolConnection();

			run.Command.ExpireSocketTimeout();
			Assert.IsFalse(run.Command.CheckTimeout());
			Assert.AreEqual(1, run.Connection.CloseCount);
			// The closed socket's pending receive fails; the timeout owns it and
			// retries on a pooled connection.
			run.Command.OnSocketError(SocketError.OperationAborted);

			Assert.AreEqual(1, run.Outcome.Clones.Count);
			TestAsyncMetricsCommand clone = run.Outcome.Clones[0];
			Assert.IsTrue(retryConnection.Sent.IsSet);
			Assert.AreSame(clone, retryConnection.Command);
			Assert.AreEqual(0, run.Outcome.Successes + run.Outcome.Failures);

			retryConnection.DeliverResponse(ReceivedBytes);
			clone.Succeed();

			Assert.AreEqual(1, run.Outcome.Successes);
			Assert.AreEqual(0, run.Outcome.Failures);
			AttemptTotals totals = run.Read();
			Assert.AreEqual(1L, totals.Retries);
			Assert.AreEqual(1L, totals.Timeouts);
			Assert.AreEqual(1L, totals.ClientTimeouts);
			Assert.AreEqual(1L, totals.NodeTimeouts);
			// The late socket callback adds one error. Node counters count events, not terminals.
			Assert.AreEqual(1L, totals.NodeErrors);
			Assert.AreEqual(1L, totals.Latency);
			Assert.AreEqual(ReceivedBytes, totals.BytesIn);
			Assert.AreEqual(SentBytes, totals.BytesOut);
			// Once when pooled for the retry, once when the clone returned it.
			Assert.AreEqual(2, retryConnection.ResetCount);
			Assert.AreEqual(0, retryConnection.CloseCount);
		}

		[TestMethod]
		public void MetricsAsyncInternalCommandNeverCompletesUserCall()
		{
			// A transaction write runs the monitor add-keys command (Internal) before the
			// user's write. The add-keys command must not complete the call. The user's write
			// does, so a failed write is recorded as a failed call.
			AsyncCluster cluster = (AsyncCluster)SuiteHelpers.asyncClient.Cluster;
			SuiteHelpers.asyncClient.DisableMetrics();
			SuiteHelpers.asyncClient.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			});

			try
			{
				using AsyncRaceHarness harness = new();

				using (ApiMetricsCall failed = cluster.BeginApiMetrics(
					MetricsOperation.Write,
					ApiExecutionMode.Deferred))
				{
					MetricsCall call = cluster.CaptureMetricsCall();
					AsyncRun addKeys = harness.Start(
						0,
						origin: CommandOrigin.Internal,
						useAmbientCall: true);
					addKeys.Connection.DeliverResponse(ReceivedBytes);
					addKeys.Command.Succeed();
					Assert.AreEqual(1, addKeys.Outcome.Successes);

					// The user's write then fails.
					call.CompleteFailure();
				}
				Assert.AreEqual(
					0L,
					SuiteHelpers.asyncClient.GetMetricsSnapshot().Cluster.Latency.Write.Buckets.Sum(),
					"The internal command completed the call as a success.");

				// Control: the user's own command completes the call.
				using (ApiMetricsCall succeeded = cluster.BeginApiMetrics(
					MetricsOperation.Write,
					ApiExecutionMode.Deferred))
				{
					AsyncRun write = harness.Start(0, useAmbientCall: true);
					write.Connection.DeliverResponse(ReceivedBytes);
					write.Command.Succeed();
				}
				Assert.AreEqual(
					1L,
					SuiteHelpers.asyncClient.GetMetricsSnapshot().Cluster.Latency.Write.Buckets.Sum());
			}
			finally
			{
				SuiteHelpers.asyncClient.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsAsyncBatchSubBatchRetryOnSameNodeRecordsOneSampleCoveringRetries()
		{
			const string secondNamespace = "metrics-record-ns2";
			ScriptedMetricsClock clock = new();
			using MetricsRecordTestServer server =
				new("BB9METRICSREC01", ResultCode.DEVICE_OVERLOAD);
			server.OnRecordRequest = _ => clock.Advance(TimeSpan.FromMilliseconds(30));
			using AsyncClient scripted = MetricsRecordTestServer.CreateAsyncClient(
				[SuiteHelpers.ns, secondNamespace],
				server);
			MetricsPolicy policy = MetricsRecordTestServer.CreateMetricsPolicy(1);
			scripted.EnableMetrics(policy);
			Node node = scripted.Cluster.Nodes[0];
			MetricsStore store = MetricsRecordTestServer.InstallStore(scripted.Cluster, policy, clock);
			BatchPolicy batchPolicy = new()
			{
				maxRetries = 2,
				sleepBetweenRetries = 0,
				socketTimeout = 3_000,
				totalTimeout = 3_000
			};

			scripted.Get(
				batchPolicy,
				CancellationToken.None,
				[
					new Key(SuiteHelpers.ns, SuiteHelpers.set, "async-same-node-retry"),
					new Key(secondNamespace, SuiteHelpers.set, "async-same-node-retry")
				]).GetAwaiter().GetResult();

			Assert.AreEqual(2, server.RecordRequests);
			Assert.AreEqual(1L, node.GetErrorCount());

			foreach (string ns in new[] { SuiteHelpers.ns, secondNamespace })
			{
				MetricsRecordChecks.AssertOneSample(store, node, ns, row => row.Batch, 60, 30);
			}
		}

		[TestMethod]
		public void MetricsAsyncClusterStatsBytesEqualActualBytesForMixedBatch()
		{
			const long batchBytes = 1_000_000;
			using MetricsRecordTestServer server = new("BB9METRICSREC01");
			using AsyncClient scripted = MetricsRecordTestServer.CreateAsyncClient(
				[SuiteHelpers.ns],
				server);
			MetricsTestState.StopTend(scripted.Cluster);
			scripted.EnableMetrics(MetricsRecordTestServer.CreateMetricsPolicy(1));
			Node node = scripted.Cluster.Nodes[0];
			NodeStats before = scripted.GetClusterStats().nodes.Single(item => item.node == node);

			MetricsTestState.RecordBatchSuccess(
				scripted.Cluster.MetricsStore,
				node,
				null,
				[SuiteHelpers.ns, "metrics-record-ns2"],
				batchBytes,
				batchBytes,
				[
					(SuiteHelpers.ns, 1, 1),
					("metrics-record-ns2", 2, 2)
				]);

			NodeStats after = scripted.GetClusterStats().nodes.Single(item => item.node == node);
			long received = after.asyncStats.BytesReceived - before.asyncStats.BytesReceived;
			long sent = after.asyncStats.BytesSent - before.asyncStats.BytesSent;
			Assert.AreEqual(batchBytes, received);
			Assert.AreEqual(batchBytes, sent);
		}

		[TestMethod]
		public void MetricsAsyncMultiNamespaceBatchProratesBytes()
		{
			const string secondNamespace = "metrics-record-ns2";
			using MetricsRecordTestServer server = new("BB9METRICSREC01");
			server.ResponseRows = _ => [0, 0, 1];
			using AsyncClient scripted = MetricsRecordTestServer.CreateAsyncClient(
				[SuiteHelpers.ns, secondNamespace],
				server);
			MetricsTestState.StopTend(scripted.Cluster);
			scripted.EnableMetrics(MetricsRecordTestServer.CreateMetricsPolicy(1));
			Node node = scripted.Cluster.Nodes[0];

			scripted.Get(
				new BatchPolicy { socketTimeout = 3_000, totalTimeout = 3_000 },
				CancellationToken.None,
				[
					new Key(SuiteHelpers.ns, SuiteHelpers.set, "async-prorate"),
					new Key(secondNamespace, SuiteHelpers.set, "async-prorate")
				]).GetAwaiter().GetResult();

			// The response has 8 + 4 x 22 = 96 bytes. The weights of the namespaces are 44 and 22.
			Assert.AreEqual(1, server.RecordRequests);
			NodeMetricsSnapshot view = MetricsTestState.ReadNodes(scripted.Cluster.MetricsStore)[node.Name];
			Assert.AreEqual(32L, MetricsTestState.FindNamespace(view, secondNamespace).BytesIn);
			Assert.AreEqual(64L, MetricsTestState.FindNamespace(view, SuiteHelpers.ns).BytesIn);
			Assert.AreEqual(96L, view.Namespaces.Sum(row => row.BytesIn));
			Assert.AreEqual(
				0L,
				view.Namespaces.Where(row => row.Name == string.Empty).Sum(row => row.BytesIn));
			Assert.AreEqual(
				96L,
				scripted.Cluster.MetricsStore.GetOrAddNode(node.Name).BytesInCounter.GetTotal());
			Assert.AreEqual(
				view.Namespaces.Sum(row => row.BytesOut),
				view.Namespaces.Where(row => row.Name != string.Empty).Sum(row => row.BytesOut));
			Assert.IsTrue(
				MetricsTestState.FindNamespace(view, secondNamespace).BytesOut >
				MetricsTestState.FindNamespace(view, SuiteHelpers.ns).BytesOut);
		}

		[TestMethod]
		public void NodeCountersCountFailuresWithMetricsNeverEnabledAsync()
		{
			AsyncClientPolicy policy = new()
			{
				clusterName = SuiteHelpers.clusterName,
				tlsPolicy = SuiteHelpers.tlsPolicy,
				authMode = SuiteHelpers.authMode,
				timeout = SuiteHelpers.timeout,
				useServicesAlternate = SuiteHelpers.useServicesAlternate
			};

			if (!string.IsNullOrEmpty(SuiteHelpers.user))
			{
				policy.user = SuiteHelpers.user;
				policy.password = SuiteHelpers.password;
			}
			using AsyncClient fresh = new(policy, SuiteHelpers.hosts);
			Assert.IsFalse(fresh.Cluster.MetricsEnabled);
			Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "node-counter-never-enabled-async");
			fresh.Put(null, CancellationToken.None, key, new Bin("b", 1))
				.GetAwaiter().GetResult();
			long errors = fresh.Cluster.Nodes.Sum(node => node.GetErrorCount());
			long namespaceErrors = fresh.Cluster.Nodes.Sum(
				node => node.GetErrorCountByNS(SuiteHelpers.ns));

			AerospikeException failure = null;

			try
			{
				fresh.Put(
					new WritePolicy
					{
						generationPolicy = GenerationPolicy.EXPECT_GEN_EQUAL,
						generation = 100_000,
						maxRetries = 0
					},
					CancellationToken.None,
					key,
					new Bin("b", 2)).GetAwaiter().GetResult();
			}
			catch (AerospikeException ae)
			{
				failure = ae;
			}

			Assert.IsNotNull(failure);
			Assert.AreEqual(ResultCode.GENERATION_ERROR, failure.Result);
			// The async OnError path counts a server result once.
			Assert.AreEqual(errors + 1, fresh.Cluster.Nodes.Sum(node => node.GetErrorCount()));
			Assert.AreEqual(
				namespaceErrors + 1,
				fresh.Cluster.Nodes.Sum(node => node.GetErrorCountByNS(SuiteHelpers.ns)));
			Assert.IsFalse(fresh.Cluster.MetricsEnabled);
			fresh.Delete(null, CancellationToken.None, key).GetAwaiter().GetResult();
		}

		[TestMethod]
		public void NodeKeyBusyCountsMatchStageForAsync()
		{
			using AsyncRaceHarness harness = new();
			AsyncRun run = harness.Start(0);
			long keyBusy = run.Node.GetKeyBusyCountByNS(SuiteHelpers.ns);

			run.Command.OnError(new AerospikeException(ResultCode.KEY_BUSY));

			// The async mapping: a key busy result adds one error and one key busy count.
			Assert.AreEqual(keyBusy + 1, run.Node.GetKeyBusyCountByNS(SuiteHelpers.ns));
			Assert.AreEqual(1L, run.Read().NodeErrors);
			Assert.AreEqual(0L, run.Read().NodeTimeouts);
		}

		private static void AssertSocketTimeoutFailure(
			AsyncRun run,
			long expectedNodeErrors = 0)
		{
			Assert.AreEqual(0, run.Outcome.Successes);
			Assert.AreEqual(1, run.Outcome.Failures);
			Assert.IsInstanceOfType(
				run.Outcome.LastFailure,
				typeof(AerospikeException.Timeout));
			Assert.AreEqual(0, run.Outcome.Clones.Count);
			AttemptTotals totals = run.Read();
			Assert.AreEqual(1L, totals.Timeouts);
			Assert.AreEqual(1L, totals.ClientTimeouts);
			Assert.AreEqual(1L, totals.NodeTimeouts);
			Assert.AreEqual(expectedNodeErrors, totals.NodeErrors);
			Assert.AreEqual(0L, totals.Errors);
			Assert.AreEqual(0L, totals.Latency);
			Assert.AreEqual(0L, totals.BytesIn);
			Assert.AreEqual(0L, totals.BytesOut);
			Assert.AreEqual(0L, totals.Retries);
			Assert.AreEqual(1, run.Connection.CloseCount);
		}

		private static void AssertOneFailure(AsyncRun run, int iteration)
		{
			Assert.AreEqual(
				0,
				run.Outcome.Successes,
				$"Iteration {iteration} reported success.");
			Assert.AreEqual(
				1,
				run.Outcome.Failures,
				$"Iteration {iteration} notified failure more than once.");
			AttemptTotals totals = run.Read();
			Assert.AreEqual(
				1L,
				totals.Errors + totals.Timeouts,
				$"Iteration {iteration} sampled failures.");
			// Both racing events count on the node (the released behavior). The error event
			// always counts one error. The timeout event counts only if it wins the state
			// change, which is the same event that the store records as the one failure.
			Assert.AreEqual(
				1L,
				totals.NodeErrors,
				$"Iteration {iteration} node errors.");
			Assert.AreEqual(
				totals.Timeouts,
				totals.NodeTimeouts,
				$"Iteration {iteration} node timeouts.");
			Assert.AreEqual(totals.Timeouts, totals.ClientTimeouts);
			Assert.AreEqual(0L, totals.Latency);
			Assert.AreEqual(0L, totals.Retries);
			Assert.IsTrue(
				run.Connection.CloseCount + run.Connection.ResetCount <= 1,
				$"Iteration {iteration} released its connection twice.");
		}

		/// <summary>
		/// Release all actions together on dedicated threads. Parallel.Invoke may
		/// inline actions on one thread, which would deadlock the barrier.
		/// </summary>
		private static void RunConcurrently(params Action[] actions)
		{
			using Barrier barrier = new(actions.Length);
			Exception[] errors = new Exception[actions.Length];
			Thread[] threads = new Thread[actions.Length];

			for (int i = 0; i < actions.Length; i++)
			{
				int index = i;
				threads[i] = new Thread(() =>
				{
					try
					{
						barrier.SignalAndWait();
						actions[index]();
					}
					catch (Exception e)
					{
						errors[index] = e;
					}
				})
				{
					IsBackground = true
				};
			}

			foreach (Thread thread in threads)
			{
				thread.Start();
			}
			foreach (Thread thread in threads)
			{
				Assert.IsTrue(thread.Join(TimeSpan.FromSeconds(30)));
			}
			foreach (Exception error in errors)
			{
				if (error != null)
				{
					throw new AssertFailedException("Concurrent action failed.", error);
				}
			}
		}

		private sealed record AttemptTotals(
			long Latency,
			long Timeouts,
			long ClientTimeouts,
			long Errors,
			long BytesIn,
			long BytesOut,
			long Retries,
			long StoreClientTimeouts,
			long NodeTimeouts,
			long NodeErrors);

		private sealed class AsyncRun
		{
			internal readonly MetricsStore Store;
			internal readonly AsyncNode Node;
			internal readonly TestAsyncMetricsCommand Command;
			internal readonly ControlledAsyncConnection Connection;
			internal readonly AsyncOutcome Outcome;
			private readonly long baseTimeouts;
			private readonly long baseErrors;

			internal AsyncRun(
				MetricsStore store,
				AsyncNode node,
				TestAsyncMetricsCommand command,
				ControlledAsyncConnection connection,
				AsyncOutcome outcome,
				long baseTimeouts,
				long baseErrors)
			{
				this.baseTimeouts = baseTimeouts;
				this.baseErrors = baseErrors;
				Store = store;
				Node = node;
				Command = command;
				Connection = connection;
				Outcome = outcome;
			}

			internal AttemptTotals Read()
			{
				ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(Store);
				NamespaceMetricsSnapshot ns = null;

				if (MetricsTestState.ReadNodes(Store).TryGetValue(Node.Name, out NodeMetricsSnapshot nodeView))
				{
					ns = nodeView.Namespaces.FirstOrDefault(row => row.Name == SuiteHelpers.ns);
				}

				return new AttemptTotals(
					ns?.Latency.Read.Buckets.Sum() ?? 0,
					ns?.Timeouts ?? 0,
					ns?.ClientTimeouts ?? 0,
					ns?.Errors ?? 0,
					ns?.BytesIn ?? 0,
					ns?.BytesOut ?? 0,
					view.CommandRetries,
					view.ClientTimeouts,
					Node.GetTimeoutCountbyNS(SuiteHelpers.ns) - baseTimeouts,
					Node.GetErrorCountByNS(SuiteHelpers.ns) - baseErrors);
			}
		}

		/// <summary>
		/// Callback and clone record shared by a command and its retries.
		/// </summary>
		private sealed class AsyncOutcome
		{
			private readonly List<TestAsyncMetricsCommand> clones = new();
			private int successes;
			private int failures;
			private volatile AerospikeException lastFailure;

			internal bool AllowClone { get; init; }
			internal int Successes => Volatile.Read(ref successes);
			internal int Failures => Volatile.Read(ref failures);
			internal AerospikeException LastFailure => lastFailure;

			internal IReadOnlyList<TestAsyncMetricsCommand> Clones
			{
				get
				{
					lock (clones)
					{
						return clones.ToArray();
					}
				}
			}

			internal void Success()
			{
				Interlocked.Increment(ref successes);
			}

			internal void Failure(AerospikeException ae)
			{
				lastFailure = ae;
				Interlocked.Increment(ref failures);
			}

			internal void AddClone(TestAsyncMetricsCommand clone)
			{
				lock (clones)
				{
					clones.Add(clone);
				}
			}
		}

		/// <summary>
		/// Dedicated node and loopback peer so controlled connections never enter
		/// a live node's pool.
		/// </summary>
		private sealed class AsyncRaceHarness : IDisposable
		{
			private static readonly FieldInfo ClusterField =
				typeof(AsyncClient).GetField(
					"cluster",
					BindingFlags.Instance | BindingFlags.NonPublic);

			private readonly AsyncCluster cluster;
			private readonly TcpListener peer;
			private readonly List<Socket> accepted = new();
			private readonly AsyncNode node;

			internal AsyncRaceHarness()
			{
				cluster = (AsyncCluster)ClusterField.GetValue(SuiteHelpers.asyncClient);
				peer = new TcpListener(IPAddress.Loopback, 0);
				peer.Start();
				int port = ((IPEndPoint)peer.LocalEndpoint).Port;
				node = new AsyncNode(
					cluster,
					new NodeValidator
					{
						name = "metrics-async-race",
						primaryHost = new Host("127.0.0.1", port),
						primaryAddress = new IPEndPoint(IPAddress.Loopback, port),
						serverVersion = cluster.Nodes[0].serverVersion
					});
			}

			internal AsyncRun Start(
				int maxRetries,
				bool allowClone = false,
				CommandOrigin origin = CommandOrigin.UserCall,
				bool useAmbientCall = false)
			{
				DrainPool();
				node.ResetErrorRate();

				MetricsStore store = new(new MetricsPolicy
				{
					Exporter = MetricsExporterMode.None,
					OperationalEnabled = true,
					Sampler = MetricsSampler.FromProbability(1)
				});
				store.AdmitNode(node);
				// The Node counters are cumulative, so each run reads its own delta.
				long baseTimeouts = node.GetTimeoutCountbyNS(SuiteHelpers.ns);
				long baseErrors = node.GetErrorCountByNS(SuiteHelpers.ns);
				AsyncOutcome outcome = new() { AllowClone = allowClone };
				TestAsyncMetricsCommand command = new(
					cluster,
					new Policy
					{
						socketTimeout = 0,
						totalTimeout = 0,
						maxRetries = maxRetries
					},
					node,
					// The ambient call is the one the command captured from the API scope.
					useAmbientCall ? null : store.BeginCommandCall(Latency.LatencyType.READ),
					outcome,
					origin);
				ControlledAsyncConnection connection = PoolConnection();

				command.Start();

				Assert.IsTrue(connection.Sent.IsSet);
				Assert.AreSame(command, connection.Command);
				Assert.AreEqual(1, connection.SendCount);
				connection.ClearCounts();
				return new AsyncRun(
					store, node, command, connection, outcome, baseTimeouts, baseErrors);
			}

			internal ControlledAsyncConnection PoolConnection()
			{
				ControlledAsyncConnection connection = new(node, Connect);
				node.PutAsyncConnection(connection);
				return connection;
			}

			private void Connect(Socket socket)
			{
				socket.Connect((IPEndPoint)peer.LocalEndpoint);
				Socket server = peer.AcceptSocket();

				lock (accepted)
				{
					accepted.Add(server);
				}
			}

			private void DrainPool()
			{
				AsyncConnection pooled;

				while ((pooled = node.GetAsyncConnection()) != null)
				{
					pooled.Close();
				}
			}

			public void Dispose()
			{
				DrainPool();
				node.Close();
				peer.Stop();

				lock (accepted)
				{
					foreach (Socket socket in accepted)
					{
						socket.Dispose();
					}
					accepted.Clear();
				}
			}
		}

		/// <summary>
		/// Real connected socket whose send/receive completions are driven by the
		/// test. Reset and close are counted so connection release is observable.
		/// </summary>
		private sealed class ControlledAsyncConnection : AsyncConnection
		{
			private int sendCount;
			private int receiveCount;
			private int resetCount;
			private int closeCount;

			internal ControlledAsyncConnection(AsyncNode node, Action<Socket> connect)
				: base(node, null)
			{
				connect(socket);
			}

			internal ManualResetEventSlim Sent { get; } = new(false);
			internal int SendCount => Volatile.Read(ref sendCount);
			internal int ReceiveCount => Volatile.Read(ref receiveCount);
			internal int ResetCount => Volatile.Read(ref resetCount);
			internal int CloseCount => Volatile.Read(ref closeCount);

			internal void ClearCounts()
			{
				Volatile.Write(ref resetCount, 0);
				Volatile.Write(ref closeCount, 0);
			}

			internal void DeliverResponse(int bytes)
			{
				((IAsyncByteProgress)command).OnBytesReceived(bytes);
			}

			public override void Connect(IPEndPoint address)
			{
				throw new InvalidOperationException(
					"Controlled connections are pooled and never opened by the command.");
			}

			public override void Send(byte[] buffer, int offset, int count)
			{
				((IAsyncByteProgress)command).OnBytesSent(SentBytes);
				Interlocked.Increment(ref sendCount);
				Sent.Set();
			}

			public override void Receive(byte[] buffer, int offset, int count)
			{
				Interlocked.Increment(ref receiveCount);
			}

			public override void Reset()
			{
				Interlocked.Increment(ref resetCount);
			}

			public override void Close()
			{
				Interlocked.Increment(ref closeCount);
				base.Close();
			}
		}

		private sealed class TestAsyncMetricsCommand : AsyncCommand
		{
			private static readonly FieldInfo MetricsCallField =
				typeof(AsyncCommand).GetField(
					"metricsCall",
					BindingFlags.Instance | BindingFlags.NonPublic);
			private static readonly FieldInfo MetricsLatencyTypeField =
				typeof(AsyncCommand).GetField(
					"metricsLatencyType",
					BindingFlags.Instance | BindingFlags.NonPublic);
			private static readonly FieldInfo CommandMetricsStartedField =
				typeof(AsyncCommand).GetField(
					"commandMetricsStarted",
					BindingFlags.Instance | BindingFlags.NonPublic);
			private static readonly FieldInfo TotalWatchField =
				typeof(AsyncCommand).GetField(
					"totalWatch",
					BindingFlags.Instance | BindingFlags.NonPublic);
			private static readonly FieldInfo SocketWatchField =
				typeof(AsyncCommand).GetField(
					"socketWatch",
					BindingFlags.Instance | BindingFlags.NonPublic);
			private static readonly MethodInfo ExecuteCommandMethod =
				typeof(AsyncCommand).GetMethod(
					"ExecuteCommand",
					BindingFlags.Instance | BindingFlags.NonPublic);

			private readonly AsyncNode target;
			private readonly AsyncOutcome outcome;

			internal TestAsyncMetricsCommand(
				AsyncCluster cluster,
				Policy policy,
				AsyncNode target,
				MetricsCall metrics,
				AsyncOutcome outcome,
				CommandOrigin origin)
				: base(cluster, policy, SuiteHelpers.ns, origin)
			{
				this.target = target;
				this.outcome = outcome;

				if (metrics != null)
				{
					MetricsCallField.SetValue(this, metrics);
				}
				MetricsLatencyTypeField.SetValue(this, Latency.LatencyType.READ);
				CommandMetricsStartedField.SetValue(this, true);
			}

			private TestAsyncMetricsCommand(TestAsyncMetricsCommand other)
				: base(other)
			{
				target = other.target;
				outcome = other.outcome;
			}

			/// <summary>
			/// Run the production attempt start: node selection, attempt metrics,
			/// pooled connection checkout and request send.
			/// </summary>
			internal void Start()
			{
				ExecuteCommandMethod.Invoke(this, null);
			}

			// With zero timeouts, any active stopwatch is already past due.
			internal void ExpireTotalTimeout()
			{
				TotalWatchField.SetValue(this, ValueStopwatch.StartNew());
			}

			internal void ExpireSocketTimeout()
			{
				SocketWatchField.SetValue(this, ValueStopwatch.StartNew());
			}

			internal void Succeed()
			{
				Finish();
			}

			protected internal override Node GetNode(Cluster cluster) => target;

			protected override Latency.LatencyType GetLatencyType() =>
				Latency.LatencyType.READ;

			protected internal override void WriteBuffer()
			{
			}

			protected internal override AsyncCommand CloneCommand()
			{
				if (!outcome.AllowClone)
				{
					return null;
				}

				TestAsyncMetricsCommand clone = new(this);
				outcome.AddClone(clone);
				return clone;
			}

			protected internal override void ParseCommand()
			{
			}

			protected internal override bool PrepareRetry(bool timeout) => true;

			protected internal override void OnSuccess()
			{
				outcome.Success();
			}

			protected internal override void OnFailure(AerospikeException ae)
			{
				outcome.Failure(ae);
			}
		}
	}
}
