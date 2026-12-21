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
	[TestClass]
	public class TestMetrics : TestSync
	{
		[TestMethod]
		public void MetricsSamplerProbabilityConversion()
		{
			MetricsSampler zero = MetricsSampler.FromProbability(0);
			MetricsSampler half = MetricsSampler.FromProbability(0.5);
			MetricsSampler minimum = MetricsSampler.FromProbability(0.0000005);
			MetricsSampler one = MetricsSampler.FromProbability(1);

			Assert.AreEqual((ulong)1_000_000, zero.Range);
			Assert.AreEqual((ulong)0, zero.Threshold);
			Assert.AreEqual((ulong)500_000, half.Threshold);
			Assert.AreEqual((ulong)1, minimum.Threshold);
			Assert.AreEqual(one.Range, one.Threshold);
		}

		[TestMethod]
		public void MetricsSamplerRejectsInvalidProbability()
		{
			AssertThrows<AerospikeException>(() => MetricsSampler.FromProbability(-0.1));
			AssertThrows<AerospikeException>(() => MetricsSampler.FromProbability(1.1));
			AssertThrows<AerospikeException>(() => MetricsSampler.FromProbability(double.NaN));
		}

		[TestMethod]
		public void MetricsSamplerDrawsOnceAtCommandEntry()
		{
			TestMetricsClock clock = new();
			TestMetricsRandom random = new(4, 5);
			MetricsPolicy policy = CreateInternalPolicy();
			policy.Sampler = new MetricsSampler { Range = 10, Threshold = 5 };
			MetricsStore session = new(policy, clock, random);

			MetricsCall sampled = session.BeginCommandCall(Latency.LatencyType.READ);
			MetricsCall rejected = session.BeginCommandCall(Latency.LatencyType.READ);

			Assert.IsTrue(sampled.Sampled);
			Assert.IsFalse(rejected.Sampled);
			Assert.AreEqual(2, random.CallCount);
			Assert.AreEqual(0, clock.TimestampCallCount);
			Assert.AreEqual(1L, MetricsTestState.ReadCluster(session).CommandCount);
			Assert.AreEqual(0, MetricsTestState.ReadNodes(session).Count);
		}

		[TestMethod]
		public void MetricsDisabledSamplerAvoidsRandomAndClock()
		{
			TestMetricsClock clock = new();
			TestMetricsRandom random = new();
			MetricsPolicy policy = CreateInternalPolicy();
			policy.Sampler = new MetricsSampler { Range = 1, Threshold = 0 };
			MetricsStore session = new(policy, clock, random);

			MetricsCall handle = session.BeginCommandCall(Latency.LatencyType.READ);

			Assert.IsFalse(handle.Sampled);
			Assert.AreEqual(0, random.CallCount);
			Assert.AreEqual(0, clock.TimestampCallCount);
			Assert.AreEqual(0L, MetricsTestState.ReadCluster(session).CommandCount);
		}

		[TestMethod]
		public void MetricsDisabledApiOwnershipDoesNotAllocate()
		{
			client.DisableMetrics();
			Cluster cluster = client.Cluster;

			for (int i = 0; i < 100; i++)
			{
				using ApiMetricsCall warmup = cluster.BeginApiMetrics(
					MetricsOperation.Read,
					ApiExecutionMode.Blocking);
			}

			long before = GC.GetAllocatedBytesForCurrentThread();

			for (int i = 0; i < 1_000; i++)
			{
				using ApiMetricsCall metrics = cluster.BeginApiMetrics(
					MetricsOperation.Read,
					ApiExecutionMode.Blocking);
			}
			long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

			Assert.AreEqual(0L, allocated);
		}

		[TestMethod]
		public void MetricsSampledCompositeChildrenDoNotReroll()
		{
			TestMetricsClock clock = new();
			TestMetricsRandom random = new(0, 9);
			MetricsPolicy policy = CreateInternalPolicy();
			policy.Sampler = new MetricsSampler { Range = 10, Threshold = 5 };
			MetricsStore session = new(policy, clock, random);

			MetricsCall call = session.BeginCall(
				MetricsOperation.Batch,
				ApiExecutionMode.Blocking);
			Assert.IsTrue(call.Sampled);
			Assert.IsNotNull(call.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.READ));
			Assert.IsNotNull(call.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.BATCH));

			Assert.AreEqual(1, random.CallCount);
			// One start timestamp for the call and one for each of the two attempts.
			Assert.AreEqual(3, clock.TimestampCallCount);
			Assert.AreEqual(1L, MetricsTestState.ReadCluster(session).CommandCount);
		}

		[TestMethod]
		public void MetricsCommandCommitsSuccessOnceAndReshapesHistograms()
		{
			Node node = client.Cluster.Nodes[0];
			TestMetricsClock clock = new() { ElapsedNanoseconds = 1_999 };
			MetricsPolicy policy = CreateInternalPolicy();
			policy.LatencyUnit = MetricsLatencyUnit.Microseconds;
			policy.LatencyColumns = 4;
			MetricsStore session = new(policy, clock, new TestMetricsRandom(0));
			MetricsCall handle = session.BeginCommandCall(Latency.LatencyType.READ);

			MetricsAttempt attempt = handle.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.READ);
			attempt.AddBytes(12, 34);
			attempt.TrySucceed(node);
			attempt.TrySucceed(node);

			NamespaceMetricsSnapshot before = GetNamespace(session, node);
			Assert.AreEqual(12L, before.BytesIn);
			Assert.AreEqual(34L, before.BytesOut);
			CollectionAssert.AreEqual(
				new long[] { 1, 0, 0, 0 },
				before.Latency.Read.Buckets.ToArray());

			MetricsPolicy reshaped = new(policy) { LatencyColumns = 5 };
			session.ApplyPolicy(reshaped);

			NamespaceMetricsSnapshot after = GetNamespace(session, node);
			Assert.AreEqual(12L, after.BytesIn);
			Assert.AreEqual(34L, after.BytesOut);
			CollectionAssert.AreEqual(
				new long[] { 0, 0, 0, 0, 0 },
				after.Latency.Read.Buckets.ToArray());
		}

		[TestMethod]
		public void MetricsLegacyReshapeKeepsInFlightHistogramUsable()
		{
			MetricsPolicy policy = CreateInternalPolicy();
			using NodeMetrics metrics = new(policy);
			Histograms inFlight = metrics.Histograms;

			metrics.Reshape(new MetricsPolicy(policy) { LatencyColumns = 5 });
			inFlight.AddLatency(SuiteHelpers.ns, Latency.LatencyType.READ, 1);

			Assert.AreNotSame(inFlight, metrics.Histograms);
			Assert.AreEqual(1L, inFlight.GetBuckets(SuiteHelpers.ns)[
				(int)Latency.LatencyType.READ].GetBucket(0));
		}

		[TestMethod]
		public void MetricsNonShapePolicyUpdatePreservesHistograms()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			MetricsStore session = new(
				policy,
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				new TestMetricsRandom(0));
			MetricsCall handle = session.BeginCommandCall(Latency.LatencyType.READ);
			handle.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.READ).TrySucceed(node);
			MetricsSettings before = session.Settings;
			long[] beforeBuckets = GetNamespace(session, node).Latency.Read.Buckets.ToArray();

			MetricsPolicy replacement = new(policy)
			{
				UsageEnabled = !policy.UsageEnabled,
				labels = new Dictionary<string, string> { ["region"] = "test" }
			};
			session.ApplyPolicy(replacement);
			MetricsSettings after = session.Settings;

			Assert.AreEqual(before.PolicyGeneration + 1, after.PolicyGeneration);
			Assert.AreEqual(before.Shape.Unit, after.Shape.Unit);
			Assert.AreEqual(before.Shape.Columns, after.Shape.Columns);
			Assert.AreEqual(before.Shape.Shift, after.Shape.Shift);
			CollectionAssert.AreEqual(
				beforeBuckets,
				GetNamespace(session, node).Latency.Read.Buckets.ToArray());
		}

		[TestMethod]
		public void MetricsNodeWriteAfterReshapeLandsInNewShape()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy firstPolicy = CreateInternalPolicy();
			firstPolicy.LatencyColumns = 4;
			MetricsStore store = new(
				firstPolicy,
				new TestMetricsClock(),
				new TestMetricsRandom());
			store.AddLatency(
				node,
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1_000_000);

			store.ApplyPolicy(new MetricsPolicy(firstPolicy) { LatencyColumns = 5 });
			store.AddLatency(
				node,
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1_000_000);

			NamespaceMetricsSnapshot view = GetNamespace(store, node);
			Assert.AreEqual(
				5,
				view.Latency.Read.Buckets.Count);
			Assert.AreEqual(
				1L,
				view.Latency.Read.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsPolicyReshapeIsEagerBeforeFirstRead()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			policy.LatencyColumns = 4;
			MetricsStore store = new(
				policy,
				new TestMetricsClock(),
				new TestMetricsRandom());
			store.AddLatency(
				node,
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1_000_000);
			MetricsHistogramShape before = store.Settings.Shape;
			MetricsTestState.AssertShape(store, before);

			store.ApplyPolicy(new MetricsPolicy(policy) { LatencyColumns = 5 });

			MetricsHistogramShape after = store.Settings.Shape;
			Assert.AreNotEqual(before, after);
			Assert.AreEqual(5, after.Columns);
			Assert.AreEqual(1, MetricsTestState.NodeEntries(store).Count);
			MetricsTestState.AssertShape(store, after);
		}

		[TestMethod]
		public void MetricsSnapshotReadsDoNotMutateHistogramState()
		{
			client.DisableMetrics();
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			policy.LatencyColumns = 4;
			MetricsStore store = new(
				policy,
				new TestMetricsClock(),
				new TestMetricsRandom());
			store.AddLatency(
				node,
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1_000_000);
			store.CompleteTend(store.StartTend(), 0);
			store.ApplyPolicy(new MetricsPolicy(policy) { LatencyColumns = 5 });
			store.AddLatency(
				node,
				SuiteHelpers.ns,
				Latency.LatencyType.WRITE,
				1_000_000);
			IReadOnlyList<object> identities = MetricsTestState.Identities(store);
			MetricsHistogramShape shape = store.Settings.Shape;

			ClusterMetricsSnapshot first = MetricsTestState.ReadCluster(store);
			NodeMetricsSnapshot firstNode = MetricsTestState.ReadNodes(store)[node.Name];
			ClusterMetricsSnapshot second = MetricsTestState.ReadCluster(store);
			NodeMetricsSnapshot secondNode = MetricsTestState.ReadNodes(store)[node.Name];
			store.CaptureDepartures();
			ClusterMetricsSnapshot third = MetricsTestState.ReadCluster(store);
			NodeMetricsSnapshot thirdNode = MetricsTestState.ReadNodes(store)[node.Name];

			MetricsTestState.AssertSameIdentities(
				identities,
				MetricsTestState.Identities(store));
			MetricsTestState.AssertShape(store, shape);
			foreach ((ClusterMetricsSnapshot view, NodeMetricsSnapshot nodeView) in new[]
			{
				(first, firstNode),
				(second, secondNode),
				(third, thirdNode)
			})
			{
				CollectionAssert.AreEqual(
					new long[] { 1, 0, 0, 0, 0 },
					MetricsTestState.FindNamespace(nodeView, SuiteHelpers.ns)
						.Latency.Write.Buckets.ToArray());
				CollectionAssert.AreEqual(
					new long[5],
					view.TendDuration.ToArray());
			}
		}

		[TestMethod]
		public void MetricsSnapshotMismatchReturnsEmptyShapeWithoutMutation()
		{
			MetricsPolicy firstPolicy = CreateInternalPolicy();
			firstPolicy.LatencyColumns = 4;
			MetricsSettings first = new(firstPolicy);
			MetricsSettings second = new(
				new MetricsPolicy(firstPolicy) { LatencyColumns = 6 },
				2,
				first.Shape);
			NodeMetrics metrics = new(null, first.Shape);
			metrics.AddOpened();
			metrics.AddConnectionLatency(1_000_000);
			metrics.AddLatencyNanoseconds(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1_000_000);
			metrics.AddFailure(SuiteHelpers.ns, MetricsFailure.Error);
			Histograms histograms = metrics.Histograms;

			NodeMetricsSnapshot stale = metrics.Snapshot(
				MetricsTestState.Runtime("node"),
				second.Shape,
				true);

			Assert.AreSame(histograms, metrics.Histograms);
			Assert.IsTrue(metrics.Histograms.Matches(first.Shape));
			Assert.AreEqual(1L, stale.Connections.Opened);
			CollectionAssert.AreEqual(
				new long[6],
				stale.Latency.Connection.Buckets.ToArray());
			NamespaceMetricsSnapshot staleNamespace =
				MetricsTestState.FindNamespace(stale, SuiteHelpers.ns);
			Assert.AreEqual(1L, staleNamespace.Errors);
			foreach (LatencyHistogramSnapshot latency in new[]
			{
				staleNamespace.Latency.Read,
				staleNamespace.Latency.Write,
				staleNamespace.Latency.Batch,
				staleNamespace.Latency.Query
			})
			{
				CollectionAssert.AreEqual(new long[6], latency.Buckets.ToArray());
			}

			NodeMetricsSnapshot current = metrics.Snapshot(
				MetricsTestState.Runtime("node"),
				first.Shape,
				true);
			Assert.AreEqual(1L, current.Latency.Connection.Buckets.Sum());
			Assert.AreEqual(
				1L,
				MetricsTestState.FindNamespace(current, SuiteHelpers.ns)
					.Latency.Read.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsClusterTendAndNodeSeriesUseTheSameBucketRule()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock { ElapsedNanoseconds = 1_500_000 },
				new TestMetricsRandom());
			store.AddLatency(
				node,
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1_500_000);
			store.RecordCallSuccess(
				MetricsOperation.Read,
				store.Clock.GetTimestamp());
			store.CompleteTend(store.StartTend(), 0);

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(store);
			long[] nodeBuckets = GetNamespace(viewNodes, node)
				.Latency.Read.Buckets.ToArray();

			Assert.AreEqual(1L, nodeBuckets.Sum());
			CollectionAssert.AreEqual(
				nodeBuckets,
				view.Latency.Read.Buckets.ToArray());
			CollectionAssert.AreEqual(nodeBuckets, view.TendDuration.ToArray());
		}

		[TestMethod]
		public void MetricsLatencyBucketsLargeShiftKeepsIncreasingLimits()
		{
			LatencyBuckets buckets = new(3, 64);

			buckets.Add(1000);

			Assert.AreEqual(0L, buckets.GetBucket(0));
			Assert.AreEqual(1L, buckets.GetBucket(1));
			Assert.AreEqual(0L, buckets.GetBucket(2));
		}

		[TestMethod]
		public void MetricsLatencyBucketsKeepCountsAboveIntRange()
		{
			LatencyBuckets buckets = new(3, 1);
			long large = int.MaxValue + 10L;

			buckets.AddBuckets(new long[] { large, 0, 0 });
			buckets.AddBuckets(new long[] { large, 0, 0 });
			buckets.Add(1);

			Assert.AreEqual(2 * large + 1, buckets.GetBucket(0));
			Assert.AreEqual(2 * large + 1, buckets.CopyBuckets()[0]);
		}

		[TestMethod]
		public void MetricsLatencyBucketUsesIntegerDivisionNotRoundUp()
		{
			LatencyBuckets fromNanoseconds = new(7, 1);
			fromNanoseconds.AddNanoseconds(1_500_000);
			Assert.AreEqual(1L, fromNanoseconds.GetBucket(0));

			LatencyBuckets fromMilliseconds = new(7, 1);
			fromMilliseconds.Add(1.5);
			Assert.AreEqual(1L, fromMilliseconds.GetBucket(0));

			LatencyBuckets justBelowTwo = new(7, 1);
			justBelowTwo.AddNanoseconds(1_999_999);
			Assert.AreEqual(1L, justBelowTwo.GetBucket(0));

			LatencyBuckets exactlyTwo = new(7, 1);
			exactlyTwo.AddNanoseconds(2_000_000);
			Assert.AreEqual(0L, exactlyTwo.GetBucket(0));
			Assert.AreEqual(1L, exactlyTwo.GetBucket(1));

			LatencyBuckets microseconds =
				new MetricsHistogramShape(MetricsLatencyUnit.Microseconds, 7, 1).CreateBuckets();
			microseconds.AddNanoseconds(1_500);
			Assert.AreEqual(1L, microseconds.GetBucket(0));
		}

		[TestMethod]
		public void MetricsLatencySumUsesConfiguredUnitWithIntegerDivision()
		{
			MetricsHistogramShape milliseconds = new(MetricsLatencyUnit.Milliseconds, 7, 1);
			NodeMetrics inMilliseconds = new(null, milliseconds);
			inMilliseconds.AddLatencyNanoseconds(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1_900_000);
			inMilliseconds.AddLatencyNanoseconds(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				2_000_000);
			inMilliseconds.AddLatencyNanoseconds(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				999_999);
			inMilliseconds.AddLatency(SuiteHelpers.ns, Latency.LatencyType.READ, 3.9);

			LatencyHistogramSnapshot read = MetricsTestState.FindNamespace(
				inMilliseconds.Snapshot(MetricsTestState.Runtime("N1"), milliseconds, true),
				SuiteHelpers.ns).Latency.Read;
			// 1 + 2 + 0 + 3: each sample is converted first, then added.
			AssertLatency(read, [2, 1, 1, 0, 0, 0, 0], 6, 4, 0, 3);

			MetricsHistogramShape microsecondShape = new(MetricsLatencyUnit.Microseconds, 7, 1);
			NodeMetrics inMicroseconds = new(null, microsecondShape);
			inMicroseconds.AddLatencyNanoseconds(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1_999);
			inMicroseconds.AddLatencyNanoseconds(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				2_500);
			inMicroseconds.AddLatency(SuiteHelpers.ns, Latency.LatencyType.READ, 1.9);

			read = MetricsTestState.FindNamespace(
				inMicroseconds.Snapshot(MetricsTestState.Runtime("N1"), microsecondShape, true),
				SuiteHelpers.ns).Latency.Read;
			// 1 + 2 + 1900 (1.9 ms in microseconds).
			AssertLatency(read, [1, 1, 0, 0, 0, 0, 1], 1903, 3, 1, 1900);
		}

		[TestMethod]
		public void MetricsSnapshotLatencyExposesBucketsSumCountMinMax()
		{
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom());
			LatencyBuckets clusterRead =
				MetricsTestState.CallLatency(store)[(int)Latency.LatencyType.READ];
			NodeMetrics node = store.GetOrAddNode("N1");

			foreach (long milliseconds in new long[] { 3, 5, 12 })
			{
				AddLatencySample(clusterRead, node, milliseconds * 1_000_000);
			}

			long[] buckets = [0, 0, 1, 1, 1, 0, 0];
			ClusterMetricsSnapshot cluster = MetricsTestState.ReadCluster(store);
			NodeMetricsSnapshot view = MetricsTestState.ReadNodes(store)["N1"];
			AssertLatency(cluster.Latency.Read, buckets, 20, 3, 3, 12);
			NamespaceMetricsSnapshot ns = MetricsTestState.FindNamespace(view, SuiteHelpers.ns);
			AssertLatency(ns.Latency.Read, buckets, 20, 3, 3, 12);
			AssertLatency(view.Latency.Connection, buckets, 20, 3, 3, 12);
			AssertLatency(cluster.Latency.Write, new long[7], 0, 0, 0, 0);
			AssertLatency(ns.Latency.Query, new long[7], 0, 0, 0, 0);

			// The merge at admission adds the sum, keeps the smaller minimum and the larger maximum.
			NodeMetrics other = store.CreateDetached();
			AddLatencyNanoseconds(other, 1_000_000);
			AddLatencyNanoseconds(other, 20_000_000);
			NodeMetrics merged = store.CreateDetached();
			merged.AddFrom(node);
			merged.AddFrom(other);
			NodeMetricsSnapshot mergedView = merged.Snapshot(
				MetricsTestState.Runtime("N2"),
				store.Settings.Shape,
				true);
			long[] mergedBuckets = [1, 0, 1, 1, 1, 1, 0];
			AssertLatency(
				MetricsTestState.FindNamespace(mergedView, SuiteHelpers.ns).Latency.Read,
				mergedBuckets,
				41,
				5,
				1,
				20);
			AssertLatency(mergedView.Latency.Connection, mergedBuckets, 41, 5, 1, 20);

			// The final copy of a departed node and the seed of a rejoined node carry them too.
			store.RetireNode(MetricsTestState.Runtime("N1"));
			DepartedEntry departed = store.CaptureDepartures().Nodes.Single();
			NodeMetricsSnapshot final = MetricsTestState.ReadDeparted(store, departed);
			AssertLatency(
				MetricsTestState.FindNamespace(final, SuiteHelpers.ns).Latency.Read,
				buckets,
				20,
				3,
				3,
				12);
			AssertLatency(final.Latency.Connection, buckets, 20, 3, 3, 12);

			NodeMetrics rejoined = store.GetOrAddNode("N1");
			AddLatencyNanoseconds(rejoined, 1_000_000);
			NodeMetricsSnapshot rejoinedView = MetricsTestState.ReadNodes(store)["N1"];
			long[] rejoinedBuckets = [1, 0, 1, 1, 1, 0, 0];
			AssertLatency(
				MetricsTestState.FindNamespace(rejoinedView, SuiteHelpers.ns).Latency.Read,
				rejoinedBuckets,
				21,
				4,
				1,
				12);
			AssertLatency(rejoinedView.Latency.Connection, rejoinedBuckets, 21, 4, 1, 12);
		}

		[TestMethod]
		public void MetricsShapeChangeResetsLatencySumCountMinMax()
		{
			MetricsPolicy policy = CreateInternalPolicy();
			MetricsPolicy[] changes =
			[
				new MetricsPolicy(policy) { LatencyColumns = 8 },
				new MetricsPolicy(policy) { LatencyShift = 2 },
				new MetricsPolicy(policy) { LatencyUnit = MetricsLatencyUnit.Microseconds }
			];

			foreach (MetricsPolicy change in changes)
			{
				MetricsStore store = new(
					policy,
					new TestMetricsClock(),
					new TestMetricsRandom());
				LatencyBuckets clusterRead =
					MetricsTestState.CallLatency(store)[(int)Latency.LatencyType.READ];
				NodeMetrics node = store.GetOrAddNode("N1");
				node.AddOpened();
				node.AddFailure(SuiteHelpers.ns, MetricsFailure.Error);
				store.BeginCountOnlyCall();
				AddLatencySample(clusterRead, node, 3_000_000);
				AddLatencySample(clusterRead, node, 9_000_000);
				ClusterMetricsSnapshot before = MetricsTestState.ReadCluster(store);
				AssertLatency(
					MetricsTestState.FindNamespace(
						MetricsTestState.ReadNodes(store)["N1"],
						SuiteHelpers.ns).Latency.Read,
					[0, 0, 1, 0, 1, 0, 0],
					12,
					2,
					3,
					9);
				Assert.AreNotEqual(0L, before.CommandCount);

				store.ApplyPolicy(change);
				int columns = store.Settings.Shape.Columns;
				ClusterMetricsSnapshot after = MetricsTestState.ReadCluster(store);
				NodeMetricsSnapshot view = MetricsTestState.ReadNodes(store)["N1"];
				NamespaceMetricsSnapshot ns = MetricsTestState.FindNamespace(view, SuiteHelpers.ns);

				Assert.AreEqual(before.CommandCount, after.CommandCount);
				Assert.AreEqual(1L, view.Connections.Opened);
				Assert.AreEqual(1L, ns.Errors);
				AssertLatency(after.Latency.Read, new long[columns], 0, 0, 0, 0);
				AssertLatency(ns.Latency.Read, new long[columns], 0, 0, 0, 0);
				AssertLatency(view.Latency.Connection, new long[columns], 0, 0, 0, 0);

				// A new sample after the reset sets the extremes again.
				AddLatencySample(
					MetricsTestState.CallLatency(store)[(int)Latency.LatencyType.READ],
					node,
					2_000_000);
				ClusterMetricsSnapshot next = MetricsTestState.ReadCluster(store);
				Assert.AreEqual(1L, next.Latency.Read.Count);
				Assert.AreEqual(next.Latency.Read.Sum, next.Latency.Read.Min);
				Assert.AreEqual(next.Latency.Read.Sum, next.Latency.Read.Max);
			}
		}

		private static void AddLatencySample(
			LatencyBuckets clusterRead,
			NodeMetrics node,
			long nanoseconds)
		{
			clusterRead.AddNanoseconds(nanoseconds);
			AddLatencyNanoseconds(node, nanoseconds);
		}

		private static void AddLatencyNanoseconds(NodeMetrics node, long nanoseconds)
		{
			node.AddLatencyNanoseconds(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				nanoseconds);
			node.AddConnectionLatency(nanoseconds);
		}

		private static void AssertLatency(
			LatencyHistogramSnapshot actual,
			long[] buckets,
			long sum,
			long count,
			long min,
			long max)
		{
			CollectionAssert.AreEqual(buckets, actual.Buckets.ToArray());
			Assert.AreEqual(sum, actual.Sum, "sum");
			Assert.AreEqual(count, actual.Count, "count");
			Assert.AreEqual(min, actual.Min, "min");
			Assert.AreEqual(max, actual.Max, "max");
		}

		[TestMethod]
		public void MetricsShapeChangeOfUnitOrShiftResetsBucketsAndKeepsCounters()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			MetricsStore store = new(
				policy,
				new TestMetricsClock(),
				new TestMetricsRandom());
			Latency.LatencyType read = Latency.LatencyType.READ;

			MetricsPolicy[] changes =
			[
				new MetricsPolicy(policy) { LatencyUnit = MetricsLatencyUnit.Microseconds },
				new MetricsPolicy(policy)
				{
					LatencyUnit = MetricsLatencyUnit.Microseconds,
					LatencyShift = 2
				}
			];

			foreach (MetricsPolicy change in changes)
			{
				store.BeginCountOnlyCall();
				store.AddBytes(node, SuiteHelpers.ns, 1, 2);
				store.AddLatency(node, SuiteHelpers.ns, read, 1_000_000);
				store.RecordCallSuccess(
					MetricsOperation.Read,
					store.Clock.GetTimestamp());
				store.CompleteTend(store.StartTend(), 0);
				ClusterMetricsSnapshot before = MetricsTestState.ReadCluster(store);
				IReadOnlyDictionary<string, NodeMetricsSnapshot> beforeNodes =
					MetricsTestState.ReadNodes(store);
				Assert.AreEqual(1L, before.TendDuration.Sum());
				Assert.AreEqual(1L, before.Latency.Read.Buckets.Sum());
				Assert.IsTrue(GetNamespace(beforeNodes, node).Latency.Read.Buckets.Sum() > 0);

				store.ApplyPolicy(change);
				ClusterMetricsSnapshot after = MetricsTestState.ReadCluster(store);
				IReadOnlyDictionary<string, NodeMetricsSnapshot> afterNodes =
					MetricsTestState.ReadNodes(store);

				Assert.AreEqual(before.CommandCount, after.CommandCount);
				Assert.AreEqual(0L, after.TendDuration.Sum());
				Assert.AreEqual(0L, after.Latency.Read.Buckets.Sum());
				Assert.AreEqual(0L, GetNamespace(afterNodes, node).Latency.Read.Buckets.Sum());
				Assert.AreEqual(change.LatencyUnit, store.Settings.Shape.Unit);
				Assert.AreEqual(change.LatencyShift, store.Settings.Shape.Shift);
			}
		}

		[TestMethod]
		public void MetricsShapeChangeResetsOnlyHistogramBuckets()
		{
			client.DisableMetrics();
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			policy.LatencyColumns = 4;
			MetricsStore store = new(
				policy,
				new TestMetricsClock(),
				new TestMetricsRandom());
			MetricsCall call = store.BeginCall(
				MetricsOperation.Read,
				ApiExecutionMode.Blocking);
			Assert.IsTrue(call.Sampled);
			call.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.READ).TryFail(
				node,
				new AerospikeException.Timeout(new Policy(), true),
				true);
			call.AddRetry();
			MetricsAttempt success = call.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.READ);
			success.AddBytes(12, 34);
			Assert.IsTrue(success.TrySucceed(node));
			call.CompleteSuccess();
			CompleteFailure(
				store,
				node,
				new AerospikeException(ResultCode.PARAMETER_ERROR),
				false);
			new ConnectionOpen(
				store,
				store.Settings,
				store.StartConnection(),
				node).Succeed(node);
			store.CompleteTend(store.StartTend(), 1);
			ClusterMetricsSnapshot before = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> beforeNodes =
				MetricsTestState.ReadNodes(store);
			Assert.AreEqual(1L, before.TendDuration.Sum());
			Assert.AreEqual(1L, before.Latency.Read.Buckets.Sum());
			AssertLatency(before.Latency.Read, [1, 0, 0, 0], 1, 1, 1, 1);

			store.ApplyPolicy(new MetricsPolicy(policy) { LatencyColumns = 5 });
			ClusterMetricsSnapshot after = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> afterNodes =
				MetricsTestState.ReadNodes(store);

			NodeMetricsSnapshot beforeNode = beforeNodes[node.Name];
			NodeMetricsSnapshot afterNode = afterNodes[node.Name];
			NamespaceMetricsSnapshot beforeNamespace = GetNamespace(beforeNodes, node);
			NamespaceMetricsSnapshot afterNamespace = GetNamespace(afterNodes, node);
			Assert.AreEqual(before.CommandCount, after.CommandCount);
			Assert.AreEqual(before.CommandRetries, after.CommandRetries);
			Assert.AreEqual(before.ClientTimeouts, after.ClientTimeouts);
			Assert.AreEqual(before.InvalidNodes, after.InvalidNodes);
			Assert.AreEqual(before.ConnectionsOpened, after.ConnectionsOpened);
			Assert.AreEqual(beforeNode.Connections.Opened, afterNode.Connections.Opened);
			Assert.AreEqual(beforeNamespace.Errors, afterNamespace.Errors);
			Assert.AreEqual(beforeNamespace.Timeouts, afterNamespace.Timeouts);
			Assert.AreEqual(
				beforeNamespace.ClientTimeouts,
				afterNamespace.ClientTimeouts);
			Assert.AreEqual(12L, afterNamespace.BytesIn);
			Assert.AreEqual(34L, afterNamespace.BytesOut);
			CollectionAssert.AreEqual(new long[5], after.TendDuration.ToArray());
			CollectionAssert.AreEqual(
				new long[5],
				after.Latency.Read.Buckets.ToArray());
			CollectionAssert.AreEqual(
				new long[5],
				afterNode.Latency.Connection.Buckets.ToArray());
			CollectionAssert.AreEqual(
				new long[5],
				afterNamespace.Latency.Read.Buckets.ToArray());
			AssertLatency(after.Latency.Read, new long[5], 0, 0, 0, 0);
			AssertLatency(afterNode.Latency.Connection, new long[5], 0, 0, 0, 0);
			AssertLatency(afterNamespace.Latency.Read, new long[5], 0, 0, 0, 0);
		}

		[TestMethod]
		public void MetricsInFlightContextsRecordOnceInNewShape()
		{
			client.DisableMetrics();
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			policy.LatencyColumns = 4;
			MetricsStore store = new(
				policy,
				new TestMetricsClock(),
				new TestMetricsRandom());
			MetricsCall call = store.BeginCall(
				MetricsOperation.Read,
				ApiExecutionMode.Blocking);
			Assert.IsTrue(call.Sampled);
			MetricsAttempt attempt = BeginReadAttempt(call);
			Assert.IsTrue(store.TryStartConnection(
				out long connectionStart,
				out MetricsSettings connectionConfig));
			ConnectionOpen connection = new(
				store,
				connectionConfig,
				connectionStart,
				node);
			long tendStart = store.StartTend();

			store.ApplyPolicy(new MetricsPolicy(policy) { LatencyColumns = 5 });
			MetricsHistogramShape shape = store.Settings.Shape;

			attempt.AddBytes(3, 4);
			Assert.IsTrue(attempt.TrySucceed(node));
			Assert.IsFalse(attempt.TrySucceed(node));
			connection.Succeed(node);
			connection.Succeed(node);
			store.CompleteTend(tendStart, 0);
			call.CompleteSuccess();

			MetricsTestState.AssertShape(store, shape);
			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(store);
			NamespaceMetricsSnapshot ns = GetNamespace(viewNodes, node);
			Assert.AreEqual(shape.Columns, store.Settings.Shape.Columns);
			Assert.AreEqual(3L, ns.BytesIn);
			Assert.AreEqual(4L, ns.BytesOut);
			CollectionAssert.AreEqual(
				new long[] { 1, 0, 0, 0, 0 },
				ns.Latency.Read.Buckets.ToArray());
			CollectionAssert.AreEqual(
				new long[] { 1, 0, 0, 0, 0 },
				viewNodes[node.Name].Latency.Connection.Buckets.ToArray());
			Assert.AreEqual(1L, view.ConnectionsOpened);
			CollectionAssert.AreEqual(
				new long[] { 1, 0, 0, 0, 0 },
				view.TendDuration.ToArray());
			CollectionAssert.AreEqual(
				new long[] { 1, 0, 0, 0, 0 },
				view.Latency.Read.Buckets.ToArray());
		}

		[TestMethod]
		public void MetricsConnectionFailurePhasesAreRecordedOnce()
		{
			MetricsStore session = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom());
			ConnectionOpen handle = BeginValidationOpen(session);

			handle.FailPhase(ConnectionFailurePhase.Auth);
			handle.FailPhase(ConnectionFailurePhase.Auth);
			handle.Fail(ConnectionFailurePhase.Auth);
			handle.Fail(ConnectionFailurePhase.Tls);

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(session);
			Assert.AreEqual(1L, view.Validation.OpenFailures);
			Assert.AreEqual(1L, view.Validation.AuthFailures);
			Assert.AreEqual(0L, view.Validation.TlsHandshakeFailures);
		}

		[TestMethod]
		public void MetricsConnectionOriginsUseValidationAndNodeScopes()
		{
			Node node = client.Cluster.Nodes[0];
			TestMetricsClock clock = new();
			MetricsStore store = new(
				CreateInternalPolicy(),
				clock,
				new TestMetricsRandom());

			ConnectionOpen validation = BeginValidationOpen(store);
			validation.Fail(ConnectionFailurePhase.Auth);

			ConnectionOpen nodeFailure = new(
				store,
				store.Settings,
				store.StartConnection(),
				node);
			nodeFailure.Fail(ConnectionFailurePhase.Tls);

			ConnectionOpen nodeSuccess = new(
				store,
				store.Settings,
				store.StartConnection(),
				node);
			nodeSuccess.Succeed(node);

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(store);
			NodeMetricsSnapshot nodeView = viewNodes[node.Name];
			Assert.AreEqual(1L, view.Validation.OpenFailures);
			Assert.AreEqual(1L, view.Validation.AuthFailures);
			Assert.AreEqual(0L, view.Validation.TlsHandshakeFailures);
			Assert.AreEqual(1L, nodeView.Connections.OpenFailures);
			Assert.AreEqual(1L, nodeView.Connections.TlsHandshakeFailures);
			Assert.AreEqual(0L, nodeView.Connections.AuthFailures);
			Assert.AreEqual(1L, nodeView.Latency.Connection.Buckets.Sum());
			Assert.AreEqual(0, nodeView.Namespaces.Count);
		}

		[TestMethod]
		public void MetricsSemanticValidatorRejectionCountsInvalidNodeOnceThroughTend()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-other-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			Cluster cluster = scripted.Cluster;
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			MetricsSnapshot before = scripted.GetMetricsSnapshot();
			int legacyBefore = cluster.InvalidNodeCount;
			int requestsBefore = server.Requests.Count;

			TendMethod.Invoke(cluster, new object[] { false });

			MetricsSnapshot after = scripted.GetMetricsSnapshot();
			// The validator reached semantic validation: metadata was returned
			// and only the cluster-name comparison rejected the node.
			string[] requests = server.Requests.Skip(requestsBefore).ToArray();
			Assert.AreEqual(1, requests.Length);
			StringAssert.Contains(requests[0], "cluster-name");
			Assert.AreEqual(0, cluster.Nodes.Length);
			Assert.AreEqual(0, after.Nodes.Count);
			Assert.AreEqual(
				before.Cluster.InvalidNodes + 1,
				after.Cluster.InvalidNodes);
			Assert.AreEqual(legacyBefore + 1, cluster.InvalidNodeCount);
			Assert.AreEqual(
				before.File.InvalidNodeCount + 1,
				after.File.InvalidNodeCount);
			Assert.AreEqual(
				before.Cluster.Validation.OpenFailures,
				after.Cluster.Validation.OpenFailures);
			Assert.AreEqual(
				before.Cluster.Validation.TlsHandshakeFailures,
				after.Cluster.Validation.TlsHandshakeFailures);
			Assert.AreEqual(
				before.Cluster.Validation.AuthFailures,
				after.Cluster.Validation.AuthFailures);
			Assert.AreEqual(
				before.Cluster.ConnectionsOpened,
				after.Cluster.ConnectionsOpened);
		}

		[TestMethod]
		public void MetricsValidatorTransportCloseIsOpenFailureAndInvalidNode()
		{
			using MetricsInfoTestServer server = new(
				ScriptedInfo("metrics-expected-cluster"),
				MetricsInfoTestServer.Mode.CloseOnAccept);
			using AerospikeClient scripted = CreateScriptedClient(server);
			Cluster cluster = scripted.Cluster;
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			MetricsSnapshot before = scripted.GetMetricsSnapshot();
			int legacyBefore = cluster.InvalidNodeCount;
			int acceptedBefore = server.AcceptedConnections;

			TendMethod.Invoke(cluster, new object[] { false });

			MetricsSnapshot after = scripted.GetMetricsSnapshot();
			Assert.AreEqual(acceptedBefore + 1, server.AcceptedConnections);
			Assert.AreEqual(0, server.Requests.Count);
			Assert.AreEqual(0, cluster.Nodes.Length);
			Assert.AreEqual(
				before.Cluster.Validation.OpenFailures + 1,
				after.Cluster.Validation.OpenFailures);
			Assert.AreEqual(
				before.Cluster.Validation.TlsHandshakeFailures,
				after.Cluster.Validation.TlsHandshakeFailures);
			Assert.AreEqual(
				before.Cluster.Validation.AuthFailures,
				after.Cluster.Validation.AuthFailures);
			Assert.AreEqual(
				before.Cluster.InvalidNodes + 1,
				after.Cluster.InvalidNodes);
			Assert.AreEqual(legacyBefore + 1, cluster.InvalidNodeCount);
		}

		[TestMethod]
		public void MetricsHeterogeneousBatchAttributesDistinctNamespaces()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0, 0));
			string first = SuiteHelpers.ns;
			string second = first + "-other";
			IReadOnlyList<string> namespaces = [first, second, first];
			BatchNode batch = new(
				node,
				[
					new Key(first, SuiteHelpers.set, "metrics-batch-a"),
					new Key(second, SuiteHelpers.set, "metrics-batch-b"),
					new Key(first, SuiteHelpers.set, "metrics-batch-c")
				]);
			Assert.IsNull(batch.ns);
			CollectionAssert.AreEquivalent(
				new[] { first, second },
				batch.MetricsNamespaces.ToArray());
			MetricsCall success = store.BeginCommandCall(Latency.LatencyType.BATCH);
			MetricsAttempt successfulAttempt = success.BeginAttempt(
				null,
				namespaces,
				Latency.LatencyType.BATCH);
			successfulAttempt.AddBytes(12, 34);
			successfulAttempt.RecordBatchRecordFailure(
				node,
				first,
				ResultCode.PARAMETER_ERROR);
			successfulAttempt.RecordBatchRecordFailure(
				node,
				second,
				ResultCode.DEVICE_OVERLOAD);
			Assert.IsTrue(successfulAttempt.TrySucceed(node));

			MetricsCall failure = store.BeginCommandCall(Latency.LatencyType.BATCH);
			Assert.IsTrue(failure.BeginAttempt(
				null,
				namespaces,
				Latency.LatencyType.BATCH).TryFail(
				node,
				new AerospikeException(ResultCode.TIMEOUT),
				true));

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(store);
			NodeMetricsSnapshot nodeView = viewNodes[node.Name];
			NamespaceMetricsSnapshot firstView = nodeView.Namespaces.Single(row => row.Name == first);
			NamespaceMetricsSnapshot secondView = nodeView.Namespaces.Single(row => row.Name == second);

			Assert.AreEqual(1L, firstView.Errors);
			Assert.AreEqual(1L, secondView.DeviceOverload);
			Assert.AreEqual(1L, firstView.ClientTimeouts);
			Assert.AreEqual(1L, secondView.ClientTimeouts);
			Assert.AreEqual(1L, view.ClientTimeouts);
			Assert.AreEqual(
				1L,
				firstView.Latency.Batch.Buckets.Sum());
			Assert.AreEqual(
				1L,
				secondView.Latency.Batch.Buckets.Sum());
			// No row carries a byte, so the bytes of the sub-batch stay on the empty-name row.
			NamespaceMetricsSnapshot emptyView = nodeView.Namespaces.Single(row => row.Name == string.Empty);
			Assert.AreEqual(12L, emptyView.BytesIn);
			Assert.AreEqual(34L, emptyView.BytesOut);
			Assert.AreEqual(0L, firstView.BytesIn);
			Assert.AreEqual(0L, firstView.BytesOut);
			Assert.AreEqual(0L, secondView.BytesIn);
			Assert.AreEqual(0L, secondView.BytesOut);
			Assert.AreEqual(0L, emptyView.Latency.Batch.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsSingleNamespaceBatchBytesStayOnItsNamespace()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));

			MetricsTestState.RecordBatchSuccess(
				store,
				node,
				SuiteHelpers.ns,
				[SuiteHelpers.ns],
				5,
				6);

			NodeMetrics entry = store.GetOrAddNode(node.Name);
			Assert.AreEqual(5L, entry.BytesInCounter.GetCountByNS(SuiteHelpers.ns));
			Assert.AreEqual(6L, entry.BytesOutCounter.GetCountByNS(SuiteHelpers.ns));
			CollectionAssert.AreEqual(
				new[] { SuiteHelpers.ns },
				entry.BytesInCounter.GetNamespaces().ToArray());
			CollectionAssert.AreEqual(
				new[] { SuiteHelpers.ns },
				entry.BytesOutCounter.GetNamespaces().ToArray());
		}

		[TestMethod]
		public void MetricsAttemptWithoutNamespaceListKeepsBytesOnItsNamespace()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));

			MetricsTestState.RecordBatchSuccess(store, node, SuiteHelpers.ns, null, 3, 4);
			// No name at all: no namespace row, and no total, gets bytes.
			MetricsTestState.RecordBatchSuccess(store, node, null, null, 100, 200);

			NodeMetrics entry = store.GetOrAddNode(node.Name);
			Assert.AreEqual(3L, entry.BytesInCounter.GetCountByNS(SuiteHelpers.ns));
			Assert.AreEqual(4L, entry.BytesOutCounter.GetCountByNS(SuiteHelpers.ns));
			CollectionAssert.AreEqual(
				new[] { SuiteHelpers.ns },
				entry.BytesInCounter.GetNamespaces().ToArray());
			CollectionAssert.AreEqual(
				new[] { SuiteHelpers.ns },
				entry.BytesOutCounter.GetNamespaces().ToArray());
		}

		[TestMethod]
		public void MetricsSingleEntryNamespaceListWithoutNsRecordsBytes()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));

			MetricsTestState.RecordBatchSuccess(store, node, null, [SuiteHelpers.ns], 3, 4);

			NodeMetrics entry = store.GetOrAddNode(node.Name);
			Assert.AreEqual(3L, entry.BytesInCounter.GetCountByNS(SuiteHelpers.ns));
			Assert.AreEqual(4L, entry.BytesOutCounter.GetCountByNS(SuiteHelpers.ns));
		}

		[TestMethod]
		public void MetricsNodeByteTotalsCountInfoAndTendBytes()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Node node = scripted.Cluster.Nodes[0];
			NodeMetrics metrics = node.GetMetrics();
			long inBefore = node.GetBytesInTotal();
			long outBefore = node.GetBytesOutTotal();
			long inRowBefore = metrics.BytesInCounter.GetCountByNS(string.Empty);
			long outRowBefore = metrics.BytesOutCounter.GetCountByNS(string.Empty);

			node.AddBytesIn(null, 7);
			node.AddBytesOut(null, 9);

			Assert.AreEqual(inBefore + 7, node.GetBytesInTotal());
			Assert.AreEqual(outBefore + 9, node.GetBytesOutTotal());
			Assert.AreEqual(
				inRowBefore + 7,
				metrics.BytesInCounter.GetCountByNS(string.Empty));
			Assert.AreEqual(
				outRowBefore + 9,
				metrics.BytesOutCounter.GetCountByNS(string.Empty));
		}

		[TestMethod]
		public void MetricsMixedBatchCounterTotalEqualsActualBytes()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			string first = SuiteHelpers.ns;
			string second = first + "-other";

			MetricsTestState.RecordBatchSuccess(
				store,
				node,
				null,
				[first, second],
				12,
				34,
				[(first, 1, 3), (second, 3, 1)]);

			// The namespace rows add up to the actual bytes, so a direct GetTotal() is true.
			NodeMetrics entry = store.GetOrAddNode(node.Name);
			Assert.AreEqual(12L, entry.BytesInCounter.GetTotal());
			Assert.AreEqual(34L, entry.BytesOutCounter.GetTotal());
			Assert.AreEqual(9L, entry.BytesInCounter.GetCountByNS(first));
			Assert.AreEqual(3L, entry.BytesInCounter.GetCountByNS(second));
			Assert.AreEqual(8L, entry.BytesOutCounter.GetCountByNS(first));
			Assert.AreEqual(26L, entry.BytesOutCounter.GetCountByNS(second));
			Assert.AreEqual(0L, entry.BytesInCounter.GetCountByNS(string.Empty));
			Assert.AreEqual(0L, entry.BytesOutCounter.GetCountByNS(string.Empty));
		}

		[TestMethod]
		public void MetricsBatchRowBytesProrateIsExactAndSumsToActual()
		{
			Assert.AreEqual(3L, BatchRowBytes.Prorate(10, 1, 3));
			Assert.AreEqual(6L, BatchRowBytes.Prorate(10, 2, 3));
			Assert.AreEqual(10L, BatchRowBytes.Prorate(10, 3, 3));
			Assert.AreEqual(2L, BatchRowBytes.Prorate(7, 3, 10));
			Assert.AreEqual(0L, BatchRowBytes.Prorate(0, 5, 10));

			// The remainder term (a % t) * c is 99_999_999_980_000_000_001 here, above ulong.MaxValue.
			const long actual = 29_999_999_999_999;
			const long total = 10_000_000_000;
			const long through = 9_999_999_999;
			Assert.AreEqual(29_999_999_996_999L, BatchRowBytes.Prorate(actual, through, total));
			Assert.AreEqual(
				(long)(new System.Numerics.BigInteger(actual) * through / total),
				BatchRowBytes.Prorate(actual, through, total));

			string[] names = ["a", "b", "c"];
			BatchRowBytes rows = new(names);

			foreach (string name in names)
			{
				rows.AddOut(name, 1);
			}
			rows.BeginInRow("a");
			rows.EndInRow(2);
			rows.BeginInRow("c");
			rows.EndInRow(1);

			Counter bytesIn = new();
			Counter bytesOut = new();
			rows.Record(bytesIn, bytesOut, string.Empty, 100, 10);

			Assert.AreEqual(3L, bytesOut.GetCountByNS("a"));
			Assert.AreEqual(3L, bytesOut.GetCountByNS("b"));
			Assert.AreEqual(4L, bytesOut.GetCountByNS("c"));
			Assert.AreEqual(10L, bytesOut.GetTotal());
			Assert.AreEqual(66L, bytesIn.GetCountByNS("a"));
			Assert.AreEqual(0L, bytesIn.GetCountByNS("b"));
			Assert.AreEqual(34L, bytesIn.GetCountByNS("c"));
			Assert.AreEqual(100L, bytesIn.GetTotal());
		}

		[TestMethod]
		public void MetricsBatchRowBytesZeroSumFallsBackToOwnNamespace()
		{
			BatchRowBytes outOnly = new(["a", "b"]);
			outOnly.AddOut("a", 5);
			Counter bytesIn = new();
			Counter bytesOut = new();

			outOnly.Record(bytesIn, bytesOut, string.Empty, 7, 20);

			Assert.AreEqual(20L, bytesOut.GetCountByNS("a"));
			Assert.AreEqual(0L, bytesOut.GetCountByNS("b"));
			Assert.AreEqual(0L, bytesOut.GetCountByNS(string.Empty));
			Assert.AreEqual(7L, bytesIn.GetCountByNS(string.Empty));
			Assert.AreEqual(0L, bytesIn.GetCountByNS("a"));
			Assert.AreEqual(0L, bytesIn.GetCountByNS("b"));

			// A row of an unknown or missing namespace, and a response row with no begin, add no weight.
			BatchRowBytes noWeight = new(["a", "b"]);
			noWeight.AddOut(null, 9);
			noWeight.AddOut("zzz", 9);
			noWeight.EndInRow(9);
			Counter fallbackIn = new();
			Counter fallbackOut = new();

			noWeight.Record(fallbackIn, fallbackOut, string.Empty, 7, 20);

			Assert.AreEqual(20L, fallbackOut.GetCountByNS(string.Empty));
			Assert.AreEqual(7L, fallbackIn.GetCountByNS(string.Empty));
			Assert.AreEqual(0L, fallbackOut.GetCountByNS("a"));
			Assert.AreEqual(0L, fallbackIn.GetCountByNS("b"));
		}

		[TestMethod]
		public void MetricsAttemptTracksRowBytesOnlyForSeveralNamespaces()
		{
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			string first = SuiteHelpers.ns;
			string second = first + "-other";

			Assert.IsNotNull(BeginBatchAttempt(store, null, [first, second]).RowBytes);
			Assert.IsNull(BeginBatchAttempt(store, first, [first]).RowBytes);
			Assert.IsNull(BeginBatchAttempt(store, null, [first, first]).RowBytes);
			Assert.IsNull(BeginBatchAttempt(store, first, null).RowBytes);
		}

		private static MetricsAttempt BeginBatchAttempt(
			MetricsStore store,
			string ns,
			IReadOnlyList<string> namespaces)
		{
			return store.BeginCommandCall(Latency.LatencyType.BATCH)
				.BeginAttempt(ns, namespaces, Latency.LatencyType.BATCH);
		}

		[TestMethod]
		public void MetricsAsyncOpeningTimeoutAndReadyAreExclusive()
		{
			AsyncCluster cluster = GetAsyncCluster();
			MetricsStore timeoutSession = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom());
			TestAsyncOpeningCommand timeoutFirst =
				new(cluster, timeoutSession, (AsyncNode)cluster.Nodes[0]);

			timeoutFirst.ExpireTotalTimeout();
			Assert.IsFalse(timeoutFirst.CheckTimeout());
			timeoutFirst.Ready();

			ClusterMetricsSnapshot timeoutView = MetricsTestState.ReadCluster(timeoutSession);
			Assert.AreEqual(1L, timeoutView.Validation.OpenFailures);
			Assert.AreEqual(0L, timeoutView.ConnectionsOpened);
			Assert.AreEqual(0, timeoutFirst.WriteCount);

			MetricsStore readySession = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom());
			TestAsyncOpeningCommand readyFirst =
				new(cluster, readySession, (AsyncNode)cluster.Nodes[0]);

			readyFirst.Ready();
			readyFirst.Ready();

			ClusterMetricsSnapshot readyView = MetricsTestState.ReadCluster(readySession);
			Assert.AreEqual(0L, readyView.Validation.OpenFailures);
			Assert.AreEqual(1L, readyView.ConnectionsOpened);
			Assert.AreEqual(1, readyFirst.WriteCount);
		}

		[TestMethod]
		public void MetricsRecoveryStoreAddsEnqueuedAndAbortedCounters()
		{
			MetricsStore session = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom());

			Assert.AreEqual(0L, MetricsTestState.ReadCluster(session).RecoverEnqueued);
			session.AddRecoverEnqueued();
			session.AddRecoverAborted();

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(session);
			Assert.AreEqual(1L, view.RecoverEnqueued);
			Assert.AreEqual(0L, view.RecoverCompleted);
			Assert.AreEqual(1L, view.RecoverAborted);
		}

		[TestMethod]
		public void MetricsRecoveryCountsAdmissionAndTerminalOnce()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node node = cluster.Nodes[0];
			byte[] buffer = new byte[64];

			// Abort twice: one aborted, and the abort of an admitted recovery stays one.
			using (RecoverFixture first = new())
			{
				ConnectionRecover recover = first.Start(node);
				recover.MarkEnqueued();
				recover.Abort();
				recover.Abort();
			}

			// Abort without an enqueue (admission rejected) counts one aborted.
			using (RecoverFixture rejected = new())
			{
				rejected.Start(node).Abort();
			}

			// Abort after completion adds nothing.
			using (RecoverFixture second = new())
			{
				ConnectionRecover recover = second.Start(node);
				recover.MarkEnqueued();
				second.SendEmptyResponse();
				Assert.IsTrue(SpinWait.SpinUntil(
					() => recover.Drain(buffer),
					TimeSpan.FromSeconds(5)));
				Assert.IsTrue(recover.IsComplete());
				recover.Abort();
			}

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			Assert.AreEqual(2L, view.RecoverEnqueued);
			Assert.AreEqual(1L, view.RecoverCompleted);
			Assert.AreEqual(2L, view.RecoverAborted);
		}

		[TestMethod]
		public void MetricsRecoveryStartedWithOperationalOffIsNotCounted()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			MetricsPolicy off = ScriptedMetricsPolicy();
			off.OperationalEnabled = false;
			off.UsageEnabled = true;
			scripted.EnableMetrics(off);
			Cluster cluster = scripted.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node node = cluster.Nodes[0];
			byte[] buffer = new byte[64];
			using RecoverFixture fixture = new();
			ConnectionRecover recover = fixture.Start(node);
			recover.MarkEnqueued();

			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Assert.AreSame(store, cluster.MetricsStore);
			fixture.SendEmptyResponse();
			Assert.IsTrue(SpinWait.SpinUntil(
				() => recover.Drain(buffer),
				TimeSpan.FromSeconds(5)));
			Assert.IsTrue(recover.IsComplete());

			// The enqueue was not counted, so the end is not counted either.
			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			Assert.AreEqual(0L, view.RecoverEnqueued);
			Assert.AreEqual(0L, view.RecoverCompleted);
			Assert.AreEqual(0L, view.RecoverAborted);
		}

		[TestMethod]
		public void MetricsRecoveryEndsInTheStoreThatCountedItsEnqueue()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			MetricsStore first = cluster.MetricsStore;
			Node node = cluster.Nodes[0];
			byte[] buffer = new byte[64];
			using RecoverFixture fixture = new();
			ConnectionRecover recover = fixture.Start(node);
			recover.MarkEnqueued();
			Assert.AreEqual(1L, MetricsTestState.ReadCluster(first).RecoverEnqueued);

			scripted.DisableMetrics();
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			MetricsStore second = cluster.MetricsStore;
			Assert.AreNotSame(first, second);
			fixture.SendEmptyResponse();
			Assert.IsTrue(SpinWait.SpinUntil(
				() => recover.Drain(buffer),
				TimeSpan.FromSeconds(5)));
			Assert.IsTrue(recover.IsComplete());

			// The new store never saw the enqueue, so it counts no end. The old store is frozen.
			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(second);
			Assert.AreEqual(0L, view.RecoverEnqueued);
			Assert.AreEqual(0L, view.RecoverCompleted);
			Assert.AreEqual(0L, view.RecoverAborted);
			Assert.AreEqual(0L, MetricsTestState.ReadCluster(first).RecoverCompleted);
		}

		[TestMethod]
		public void MetricsDisableStopsReporterBeforeFinalSnapshot()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			Cluster cluster = scripted.Cluster;
			Node node = cluster.Nodes[0];
			GatedExporter exporter = new(node.Name);
			scripted.EnableMetrics(GatedPolicy(TimeSpan.FromHours(1), exporter));
			RemoveClusterNode(cluster, node);
			MetricsManager manager = GetManager(cluster);
			FieldInfo frozenField = typeof(MetricsManager).GetField(
				"frozenSnapshot",
				BindingFlags.Instance | BindingFlags.NonPublic);

			try
			{
				// The same delivery with a short interval wakes the running reporter. Its
				// first periodic export holds the pending departed line and blocks.
				scripted.EnableMetrics(GatedPolicy(TimeSpan.FromMilliseconds(20), exporter));
				Assert.IsTrue(exporter.Entered.Wait(TimeSpan.FromSeconds(5)));
				Task disable = Task.Run(scripted.DisableMetrics);

				// If disable builds its final snapshot while the periodic export is in
				// flight, the frozen snapshot appears here. Disable that stops the reporter
				// first stays in the join, so the wait ends by the timeout.
				SpinWait.SpinUntil(
					() => frozenField.GetValue(manager) != null,
					TimeSpan.FromMilliseconds(500));
				exporter.Release.Set();
				Assert.IsTrue(disable.Wait(TimeSpan.FromSeconds(10)));

				(bool OnReporter, bool HasDeparted)[] exports = exporter.Exports;
				Assert.AreEqual(
					1,
					exports.Count(item => item.HasDeparted),
					"The departed line goes to the exporter once.");
				Assert.IsFalse(
					exports[^1].OnReporter,
					"The final export is the last export.");
			}
			finally
			{
				exporter.Release.Set();
			}
		}

		[TestMethod]
		public void MetricsReconfigureDoesNotJoinReporterUnderListenerLock()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			Cluster cluster = scripted.Cluster;
			MetricsManager manager = GetManager(cluster);
			GatedExporter exporter = new();
			GatedExporter added = new();
			added.Release.Set();
			scripted.EnableMetrics(GatedPolicy(TimeSpan.FromMilliseconds(20), exporter));
			MetricsReporter old = manager.Reporter;
			FieldInfo stopping = typeof(MetricsReporter).GetField(
				"stopping",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Task reconfigure = null;
			bool lockTaken = false;

			try
			{
				Assert.IsTrue(exporter.Entered.Wait(TimeSpan.FromSeconds(5)));
				MetricsPolicy changed = GatedPolicy(TimeSpan.FromMilliseconds(20), exporter);
				changed.AddExporter(added);
				reconfigure = Task.Run(() => scripted.EnableMetrics(changed));
				Assert.IsTrue(SpinWait.SpinUntil(
					() => (bool)stopping.GetValue(old),
					TimeSpan.FromSeconds(5)));

				// The old reporter waits for the blocked export. The tend thread must not wait
				// on the listener lock while it does.
				Monitor.TryEnter(
					cluster.listenerLock,
					TimeSpan.FromSeconds(1),
					ref lockTaken);
				Assert.IsTrue(
					lockTaken,
					"The reporter join must not run while listenerLock is held.");
				Assert.IsFalse(reconfigure.IsCompleted);
			}
			finally
			{
				if (lockTaken)
				{
					Monitor.Exit(cluster.listenerLock);
				}
				exporter.Release.Set();
			}

			Assert.IsTrue(reconfigure.Wait(TimeSpan.FromSeconds(10)));
			Assert.AreNotSame(old, manager.Reporter);
		}

		[TestMethod]
		public void MetricsReconfigureListenerFailureKeepsReporterRunning()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			Cluster cluster = scripted.Cluster;
			MetricsManager manager = GetManager(cluster);
			GatedExporter exporter = new();
			exporter.Release.Set();
			scripted.EnableMetrics(GatedPolicy(TimeSpan.FromMilliseconds(20), exporter));
			Assert.IsTrue(exporter.Entered.Wait(TimeSpan.FromSeconds(5)));
			MetricsPolicy changed = GatedPolicy(TimeSpan.FromMilliseconds(20), exporter);
			changed.AddExporter(new GatedExporter());
			changed.Listener = new FailingMetricsListener();

			AssertThrows<InvalidOperationException>(() => scripted.EnableMetrics(changed));

			Assert.IsNotNull(manager.Reporter);
			int count = exporter.Count;
			Assert.IsTrue(SpinWait.SpinUntil(
				() => exporter.Count >= count + 2,
				TimeSpan.FromSeconds(5)));
		}

		[TestMethod]
		public void MetricsExplicitEnableDropsSlotsOfExportersLeftThePolicy()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			MetricsManager manager = GetManager(scripted.Cluster);
			Dictionary<IMetricsExporter, MetricsManager.ExporterSlot> slots =
				(Dictionary<IMetricsExporter, MetricsManager.ExporterSlot>)
				typeof(MetricsManager).GetField(
					"slotsByExporter",
					BindingFlags.Instance | BindingFlags.NonPublic).GetValue(manager);
			GatedExporter first = new();
			GatedExporter second = new();
			first.Release.Set();
			second.Release.Set();

			scripted.EnableMetrics(GatedPolicy(TimeSpan.FromHours(1), first));
			Assert.IsTrue(slots.ContainsKey(first));

			scripted.EnableMetrics(GatedPolicy(TimeSpan.FromHours(1), second));

			Assert.IsFalse(slots.ContainsKey(first));
			Assert.IsTrue(slots.ContainsKey(second));
			Assert.AreEqual(1, slots.Count);
		}

		private static MetricsPolicy GatedPolicy(
			TimeSpan interval,
			IMetricsExporter exporter)
		{
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = interval,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			};
			policy.AddExporter(exporter);
			return policy;
		}

		private static MetricsManager GetManager(Cluster cluster)
		{
			return (MetricsManager)typeof(Cluster)
				.GetField("metricsManager", BindingFlags.Instance | BindingFlags.NonPublic)
				.GetValue(cluster);
		}

		[TestMethod]
		public void MetricsRetiredNodeMetricsIgnoresWritesAndKeepsFinalCopy()
		{
			MetricsStore store = new(CreateInternalPolicy());
			NodeMetrics metrics = store.GetOrAddNode("N1");
			metrics.AddBytes("ns", 5, 6);
			metrics.AddOpened();

			store.RetireNode(MetricsTestState.Runtime("N1"));

			// Q1: a write through a reference that was taken before the removal is ignored.
			metrics.AddBytes("ns", 7, 8);
			metrics.AddOpened();
			metrics.AddLatency("ns", Latency.LatencyType.READ, 1);
			metrics.AddFailure("ns", MetricsFailure.Error);

			Assert.IsTrue(metrics.Retired);
			NodeMetricsSnapshot departed = MetricsTestState.ReadDeparted(
				store,
				store.CaptureDepartures().Nodes.Single());
			NamespaceMetricsSnapshot row = MetricsTestState.FindNamespace(departed, "ns");
			Assert.AreEqual(1L, departed.Connections.Opened);
			Assert.AreEqual(5L, row.BytesIn);
			Assert.AreEqual(6L, row.BytesOut);
			Assert.AreEqual(0L, row.Errors);
			Assert.AreEqual(0L, row.Latency.Read.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsCallSamplingPropagatesWithoutChildDecision()
		{
			Node node = client.Cluster.Nodes[0];
			TestMetricsRandom random = new(0, 9);
			MetricsPolicy policy = CreateInternalPolicy();
			policy.Sampler = new MetricsSampler { Range = 10, Threshold = 5 };
			MetricsStore session = new(
				policy,
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				random);
			MetricsCall context = session.BeginCall(
				MetricsOperation.Read,
				ApiExecutionMode.Blocking);

			MetricsAttempt first = BeginReadAttempt(context);
			MetricsAttempt second = BeginReadAttempt(context);

			Assert.IsNotNull(first);
			Assert.IsNotNull(second);
			Assert.AreEqual(1, random.CallCount);
			first.TrySucceed(node);
			second.TrySucceed(node);
			Assert.AreEqual(
				2L,
				GetNamespace(session, node)
					.Latency.Read.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsBatchPartialFailureRecordsOnFirstTransition()
		{
			MetricsStore session = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			BatchStatus status = new(true);
			status.SetCommandMetrics(session.BeginCountOnlyCall());

			status.SetRowError();
			Assert.AreEqual(1L, MetricsTestState.ReadCluster(session).BatchPartialFailures);
			status.SetRowError();
			Assert.AreEqual(1L, MetricsTestState.ReadCluster(session).BatchPartialFailures);
		}

		[TestMethod]
		public void MetricsBatchPartialFailureHonorsSamplingAndEarlyTransition()
		{
			MetricsPolicy rejectedPolicy = CreateInternalPolicy();
			rejectedPolicy.Sampler = new MetricsSampler { Range = 1, Threshold = 0 };
			MetricsStore rejected = new(
				rejectedPolicy,
				new TestMetricsClock(),
				new TestMetricsRandom());
			BatchStatus rejectedStatus = new(true);
			rejectedStatus.SetCommandMetrics(rejected.BeginCountOnlyCall());
			rejectedStatus.SetRowError();
			Assert.AreEqual(0L, MetricsTestState.ReadCluster(rejected).BatchPartialFailures);

			MetricsStore sampled = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			BatchStatus earlyStatus = new(true);
			earlyStatus.SetRowError();
			earlyStatus.SetCommandMetrics(sampled.BeginCountOnlyCall());
			Assert.AreEqual(1L, MetricsTestState.ReadCluster(sampled).BatchPartialFailures);
		}

		[TestMethod]
		public void MetricsCommandClassifiesTerminalFailures()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore session = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0, 0, 0, 0, 0, 0));

			CompleteFailure(session, node, new AerospikeException.Timeout(new Policy(), true), true);
			CompleteFailure(session, node, new AerospikeException.Timeout(new Policy(), false), false);
			CompleteFailure(session, node, new AerospikeException(ResultCode.KEY_BUSY), false);
			CompleteFailure(session, node, new AerospikeException(ResultCode.RECORD_TOO_BIG), false);
			CompleteFailure(session, node, new AerospikeException(ResultCode.DEVICE_OVERLOAD), false);
			CompleteFailure(session, node, new AerospikeException(ResultCode.PARAMETER_ERROR), false);

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(session);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(session);
			NamespaceMetricsSnapshot ns = GetNamespace(viewNodes, node);
			Assert.AreEqual(1L, view.ClientTimeouts);
			Assert.AreEqual(1L, view.ServerTimeouts);
			Assert.AreEqual(2L, ns.Timeouts);
			Assert.AreEqual(1L, ns.KeyBusy);
			Assert.AreEqual(1L, ns.RecordTooBig);
			Assert.AreEqual(1L, ns.DeviceOverload);
			Assert.AreEqual(1L, ns.Errors);
		}

		[TestMethod]
		public void MetricsApiSamplingHasOneDecisionAndNoChildReroll()
		{
			TestMetricsClock clock = new();
			TestMetricsRandom random = new(4, 9);
			MetricsPolicy policy = CreateInternalPolicy();
			policy.Sampler = new MetricsSampler { Range = 10, Threshold = 5 };
			MetricsStore store = new(policy, clock, random);

			MetricsCall call = store.BeginCall(
				MetricsOperation.Batch,
				ApiExecutionMode.Blocking);

			MetricsAttempt first = call.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.BATCH);
			MetricsAttempt retry = call.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.BATCH);

			Assert.IsNotNull(first);
			Assert.IsNotNull(retry);
			Assert.AreEqual(1, random.CallCount);
		}

		[TestMethod]
		public void MetricsZeroFullDisabledAndUninstrumentedAvoidRandom()
		{
			foreach ((ulong threshold, bool expected) in new[]
			{
				(0UL, false),
				(10UL, true)
			})
			{
				TestMetricsRandom random = new(7);
				MetricsPolicy policy = CreateInternalPolicy();
				policy.Sampler = new MetricsSampler { Range = 10, Threshold = threshold };
				MetricsStore store = new(policy, new TestMetricsClock(), random);

				MetricsCall read = store.BeginCall(
					MetricsOperation.Read,
					ApiExecutionMode.Blocking);
				Assert.AreEqual(expected, read.Sampled);
				Assert.AreEqual(0, random.CallCount);
				Assert.IsFalse(store.BeginCall(
					MetricsOperation.Uninstrumented,
					ApiExecutionMode.Blocking).Sampled);
				Assert.AreEqual(0, random.CallCount);

				if (!expected)
				{
					MetricsCall query = store.BeginCall(
						MetricsOperation.Query,
						ApiExecutionMode.Blocking);
					query.CompleteAbandoned();
					Assert.AreEqual(0L, MetricsTestState.ReadCluster(store).QueryAbandoned);
				}
			}

			TestMetricsRandom disabledRandom = new(0);
			MetricsPolicy disabledPolicy = CreateInternalPolicy();
			disabledPolicy.OperationalEnabled = false;
			MetricsStore disabled = new(
				disabledPolicy,
				new TestMetricsClock(),
				disabledRandom);
			Assert.IsFalse(disabled.BeginCall(
				MetricsOperation.Query,
				ApiExecutionMode.Blocking).Sampled);
			Assert.AreEqual(0, disabledRandom.CallCount);
		}

		[TestMethod]
		public void MetricsAttemptsRecordEachFailureAndSuccessOnlyLatency()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				new TestMetricsRandom(0));
			MetricsCall call = store.BeginCall(
				MetricsOperation.Read,
				ApiExecutionMode.Blocking);

			BeginReadAttempt(call).TryFail(
				node,
				new AerospikeException.Timeout(new Policy(), true),
				true);
			call.AddRetry();
			BeginReadAttempt(call).TryFail(
				node,
				new AerospikeException(ResultCode.PARAMETER_ERROR),
				false);
			call.AddRetry();
			BeginReadAttempt(call).TrySucceed(node);
			call.CompleteSuccess();

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(store);
			NamespaceMetricsSnapshot ns = GetNamespace(viewNodes, node);
			Assert.AreEqual(1L, ns.Timeouts);
			Assert.AreEqual(1L, ns.ClientTimeouts);
			Assert.AreEqual(0L, ns.ServerTimeouts);
			Assert.AreEqual(1L, ns.Errors);
			Assert.AreEqual(1L, ns.Latency.Read.Buckets.Sum());
			Assert.AreEqual(
				1L,
				view.Latency.Read.Buckets.Sum());
			Assert.AreEqual(1L, view.ClientTimeouts);
			Assert.AreEqual(2L, view.CommandRetries);
		}

		[TestMethod]
		public void MetricsAttemptTerminalRaceCommitsOnce()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				new TestMetricsRandom(0));
			MetricsCall command = store.BeginCommandCall(Latency.LatencyType.READ);
			MetricsAttempt attempt = BeginReadAttempt(command);

			Parallel.Invoke(
				() => attempt.TryFail(
					node,
					new AerospikeException.Timeout(new Policy(), true),
					true),
				() => attempt.TrySucceed(node),
				() => attempt.TryFail(
					node,
					new AerospikeException(ResultCode.PARAMETER_ERROR),
					false));

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(store);
			NamespaceMetricsSnapshot ns = GetNamespace(viewNodes, node);
			long terminals =
				ns.Timeouts +
				ns.Errors +
				ns.Latency.Read.Buckets.Sum();
			Assert.AreEqual(1L, terminals);
			Assert.IsTrue(view.ClientTimeouts == 0 || view.ClientTimeouts == 1);
		}

		[TestMethod]
		public void MetricsBatchRecordFailureAfterAttemptTerminalIsIgnored()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				new TestMetricsRandom(0));
			MetricsCall command = store.BeginCommandCall(Latency.LatencyType.BATCH);
			MetricsAttempt attempt = command.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.BATCH);

			Assert.IsTrue(attempt.TrySucceed(node));
			attempt.RecordBatchRecordFailure(
				node,
				SuiteHelpers.ns,
				ResultCode.KEY_BUSY);

			NamespaceMetricsSnapshot ns = GetNamespace(store, node);
			Assert.AreEqual(0L, ns.KeyBusy);
			Assert.AreEqual(0L, ns.Errors);
			Assert.AreEqual(
				1L,
				ns.Latency.Batch.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsBatchExpectedMissIsSuccessEquivalent()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				new TestMetricsRandom(0));
			MetricsCall command = store.BeginCommandCall(Latency.LatencyType.BATCH);
			MetricsAttempt attempt = command.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.BATCH);

			attempt.RecordBatchRecordFailure(
				node,
				SuiteHelpers.ns,
				ResultCode.KEY_NOT_FOUND_ERROR);
			Assert.IsTrue(attempt.TrySucceed(node));

			NamespaceMetricsSnapshot ns = GetNamespace(store, node);
			Assert.AreEqual(0L, ns.Errors);
			Assert.AreEqual(0L, ns.KeyBusy);
			Assert.AreEqual(0L, ns.DeviceOverload);
			Assert.AreEqual(
				1L,
				ns.Latency.Batch.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsStaleAttemptFailureDoesNotWriteStore()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			MetricsAttempt attempt = BeginReadAttempt(
				store.BeginCommandCall(Latency.LatencyType.READ));

			store.Freeze();
			Assert.IsTrue(attempt.TryFail(
				node,
				new AerospikeException(ResultCode.PARAMETER_ERROR),
				false));
			Assert.IsFalse(attempt.TryFail(
				node,
				new AerospikeException(ResultCode.PARAMETER_ERROR),
				false));

			Assert.AreEqual(0, MetricsTestState.ReadNodes(store).Count);
		}

		[TestMethod]
		public void MetricsCountOnlySuppressesOperationalAttemptMetrics()
		{
			Node node = client.Cluster.Nodes[0];
			long errors = node.GetErrorCount();
			MetricsStore store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			MetricsCall command = store.BeginCall(
				MetricsOperation.CountOnly,
				ApiExecutionMode.Blocking);

			// A count-only command records no attempt, but it counts its retries.
			Assert.IsNull(command.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.WRITE));
			command.AddRetry();

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(store);
			Assert.AreEqual(1L, view.CommandCount);
			Assert.AreEqual(1L, view.CommandRetries);
			Assert.AreEqual(0, viewNodes.Count);
			Assert.AreEqual(errors, node.GetErrorCount());
		}

		[TestMethod]
		public void MetricsUsageSkipsNonDataCountOnlyCalls()
		{
			client.DisableMetrics();
			client.EnableMetrics(CreateInternalPolicy());

			try
			{
				Action[] calls =
				[
					() => client.SetXDRFilter(
						null,
						"metrics-usage-missing-dc",
						SuiteHelpers.ns,
						Exp.Build(Exp.Val(true))),
					() => client.RemoveUdf(null, "metrics-usage-missing.lua"),
					() => client.DropIndex(
						null,
						SuiteHelpers.ns,
						"metrics-usage-set",
						"metrics_usage_missing_index"),
					() => client.Truncate(null, SuiteHelpers.ns, "metrics-usage-truncate", null)
				];

				foreach (Action call in calls)
				{
					MetricsSnapshot before = client.GetMetricsSnapshot();

					try
					{
						call();
					}
					catch (AerospikeException)
					{
						// The target does not exist. The usage rule does not depend on the result.
					}

					MetricsSnapshot after = client.GetMetricsSnapshot();
					Assert.AreEqual(before.Usage.ApiBlocking, after.Usage.ApiBlocking);
					Assert.AreEqual(before.Usage.ApiDeferred, after.Usage.ApiDeferred);
					Assert.AreEqual(before.Usage.ApiBackground, after.Usage.ApiBackground);
					Assert.AreEqual(
						before.Cluster.CommandCount + 1,
						after.Cluster.CommandCount);
				}
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public async Task MetricsUsageKeepsDataCountOnlyCalls()
		{
			client.DisableMetrics();
			client.EnableMetrics(CreateInternalPolicy());

			try
			{
				Statement statement = new();
				statement.SetNamespace(SuiteHelpers.ns);
				statement.SetSetName("metrics-usage-data");

				AssertDataCall(() => client.Commit(new Txn()), blocking: 1, background: 0);
				AssertDataCall(() => client.Abort(new Txn()), blocking: 1, background: 0);
				AssertDataCall(
					() => client.Execute(
						null,
						statement,
						Operation.Put(new Bin("metrics-usage", 1))),
					blocking: 0,
					background: 1);
				AssertDataCall(
					() => client.Execute(
						null,
						statement,
						"metrics-usage-missing",
						"missing"),
					blocking: 0,
					background: 1);
			}
			finally
			{
				client.DisableMetrics();
			}

			AsyncClient asyncClient = (AsyncClient)SuiteHelpers.asyncClient;
			asyncClient.DisableMetrics();
			asyncClient.EnableMetrics(CreateInternalPolicy());

			try
			{
				MetricsSnapshot before = asyncClient.GetMetricsSnapshot();
				await RunAsyncTxnCall((listener) => asyncClient.Commit(listener, new Txn()));
				await RunAsyncTxnCall((listener) => asyncClient.Abort(listener, new Txn()));

				MetricsSnapshot after = asyncClient.GetMetricsSnapshot();
				Assert.AreEqual(before.Usage.ApiDeferred + 2, after.Usage.ApiDeferred);
				Assert.AreEqual(before.Cluster.CommandCount + 2, after.Cluster.CommandCount);
			}
			finally
			{
				asyncClient.DisableMetrics();
			}
		}

		private void AssertDataCall(Action call, long blocking, long background)
		{
			MetricsSnapshot before = client.GetMetricsSnapshot();

			try
			{
				call();
			}
			catch (AerospikeException)
			{
				// The usage rule does not depend on the result.
			}

			MetricsSnapshot after = client.GetMetricsSnapshot();
			Assert.AreEqual(before.Usage.ApiBlocking + blocking, after.Usage.ApiBlocking);
			Assert.AreEqual(before.Usage.ApiBackground + background, after.Usage.ApiBackground);
			Assert.AreEqual(before.Cluster.CommandCount + 1, after.Cluster.CommandCount);
		}

		private static async Task RunAsyncTxnCall(Action<TxnCompletion> start)
		{
			TxnCompletion listener = new();
			start(listener);
			await listener.Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
		}

		private sealed class TxnCompletion : CommitListener, AbortListener
		{
			internal readonly TaskCompletionSource Done =
				new(TaskCreationOptions.RunContinuationsAsynchronously);

			public void OnSuccess(CommitStatus.CommitStatusType status) => Done.TrySetResult();

			public void OnSuccess(AbortStatus.AbortStatusType status) => Done.TrySetResult();

			public void OnFailure(AerospikeException.Commit exception) => Done.TrySetResult();
		}

		private const string SecondNamespace = "metrics-record-ns2";
		private static readonly TimeSpan AttemptTime = TimeSpan.FromMilliseconds(30);

		private static BatchPolicy RetryBatchPolicy()
		{
			return new BatchPolicy
			{
				maxRetries = 2,
				sleepBetweenRetries = 0,
				socketTimeout = 3_000,
				totalTimeout = 3_000
			};
		}

		private static Key[] TwoNamespaceKeys(string name)
		{
			return
			[
				new Key(SuiteHelpers.ns, SuiteHelpers.set, name),
				new Key(SecondNamespace, SuiteHelpers.set, name)
			];
		}

		// A batch of one key runs as a single-record command, so a batch needs two keys.
		private static Key[] SameNamespaceKeys(string name)
		{
			return
			[
				new Key(SuiteHelpers.ns, SuiteHelpers.set, name + "-1"),
				new Key(SuiteHelpers.ns, SuiteHelpers.set, name + "-2")
			];
		}

		[TestMethod]
		public void MetricsBatchSubBatchRetryOnSameNodeRecordsOneSampleCoveringRetries()
		{
			ScriptedMetricsClock clock = new();
			using MetricsRecordTestServer server =
				new("BB9METRICSREC01", ResultCode.DEVICE_OVERLOAD);
			server.OnRecordRequest = _ => clock.Advance(AttemptTime);
			using AerospikeClient scripted = MetricsRecordTestServer.CreateClient(
				[SuiteHelpers.ns, SecondNamespace],
				server);
			MetricsPolicy policy = MetricsRecordTestServer.CreateMetricsPolicy(1);
			scripted.EnableMetrics(policy);
			Node node = scripted.Cluster.Nodes[0];
			MetricsStore store = MetricsRecordTestServer.InstallStore(scripted.Cluster, policy, clock);

			scripted.Get(RetryBatchPolicy(), TwoNamespaceKeys("same-node-retry"));

			Assert.AreEqual(2, server.RecordRequests);
			// The failed attempt counts one error. The retry and its success add no error.
			Assert.AreEqual(1L, node.GetErrorCount());

			foreach (string ns in new[] { SuiteHelpers.ns, SecondNamespace })
			{
				MetricsRecordChecks.AssertOneSample(store, node, ns, row => row.Batch, 60, 30);
			}

			// Bytes come from the successful attempt only. The answer has no rows, so the response
			// bytes stay on the empty-name row. The request bytes are split by row bytes.
			NodeMetricsSnapshot afterRetry = MetricsTestState.ReadNodes(store)[node.Name];
			Assert.AreEqual(30L, afterRetry.Namespaces.Sum(row => row.BytesIn));
			Assert.AreEqual(30L, MetricsTestState.FindNamespace(afterRetry, string.Empty).BytesIn);
			long firstBytes = MetricsTestState.FindNamespace(afterRetry, SuiteHelpers.ns).BytesOut;
			long secondBytes = MetricsTestState.FindNamespace(afterRetry, SecondNamespace).BytesOut;
			Assert.IsTrue(firstBytes > 0);
			Assert.IsTrue(secondBytes > firstBytes);
			Assert.AreEqual(
				afterRetry.Namespaces.Sum(row => row.BytesOut),
				firstBytes + secondBytes);
			Assert.AreEqual(0L, MetricsTestState.FindNamespace(afterRetry, string.Empty).BytesOut);

			scripted.Get(RetryBatchPolicy(), TwoNamespaceKeys("same-node-retry"));

			Assert.AreEqual(3, server.RecordRequests);
			NodeMetricsSnapshot afterSecond = MetricsTestState.ReadNodes(store)[node.Name];
			Assert.AreEqual(
				2 * firstBytes,
				MetricsTestState.FindNamespace(afterSecond, SuiteHelpers.ns).BytesOut);
			Assert.AreEqual(
				2 * secondBytes,
				MetricsTestState.FindNamespace(afterSecond, SecondNamespace).BytesOut);
		}

		[TestMethod]
		public void MetricsBatchMixedNamespaceResponseRowsProrateBytesIn()
		{
			using MetricsRecordTestServer server = new("BB9METRICSREC01");
			server.ResponseRows = _ => [0, 0, 1];
			using AerospikeClient scripted = MetricsRecordTestServer.CreateClient(
				[SuiteHelpers.ns, SecondNamespace],
				server);
			scripted.EnableMetrics(MetricsRecordTestServer.CreateMetricsPolicy(1));
			Node node = scripted.Cluster.Nodes[0];

			scripted.Get(RetryBatchPolicy(), TwoNamespaceKeys("prorate-response"));

			// The response has 8 + 4 x 22 = 96 bytes. The weights of the namespaces are 44 and 22.
			Assert.AreEqual(1, server.RecordRequests);
			MetricsStore store = scripted.Cluster.MetricsStore;
			NodeMetricsSnapshot view = MetricsTestState.ReadNodes(store)[node.Name];
			Assert.AreEqual(32L, MetricsTestState.FindNamespace(view, SecondNamespace).BytesIn);
			Assert.AreEqual(64L, MetricsTestState.FindNamespace(view, SuiteHelpers.ns).BytesIn);
			Assert.AreEqual(96L, view.Namespaces.Sum(row => row.BytesIn));
			Assert.AreEqual(
				0L,
				view.Namespaces.Where(row => row.Name == string.Empty).Sum(row => row.BytesIn));
			Assert.AreEqual(96L, store.GetOrAddNode(node.Name).BytesInCounter.GetTotal());
			Assert.AreEqual(
				view.Namespaces.Sum(row => row.BytesOut),
				view.Namespaces.Where(row => row.Name != string.Empty).Sum(row => row.BytesOut));
			Assert.IsTrue(
				MetricsTestState.FindNamespace(view, SecondNamespace).BytesOut >
				MetricsTestState.FindNamespace(view, SuiteHelpers.ns).BytesOut);
		}

		[TestMethod]
		public void MetricsBatchOperateListMixedNamespaceProratesBytes()
		{
			using MetricsRecordTestServer server = new("BB9METRICSREC01");
			server.ResponseRows = _ => [0, 0, 1];
			using AerospikeClient scripted = MetricsRecordTestServer.CreateClient(
				[SuiteHelpers.ns, SecondNamespace],
				server);
			scripted.EnableMetrics(MetricsRecordTestServer.CreateMetricsPolicy(1));
			Node node = scripted.Cluster.Nodes[0];
			Key[] keys = TwoNamespaceKeys("prorate-operate-list");
			List<BatchRecord> records = [new BatchDelete(keys[0]), new BatchDelete(keys[1])];

			scripted.Operate(RetryBatchPolicy(), records);

			// The response is the same as in the read test: 96 bytes, shares 64 and 32.
			Assert.AreEqual(1, server.RecordRequests);
			MetricsStore store = scripted.Cluster.MetricsStore;
			NodeMetricsSnapshot view = MetricsTestState.ReadNodes(store)[node.Name];
			Assert.AreEqual(64L, MetricsTestState.FindNamespace(view, SuiteHelpers.ns).BytesIn);
			Assert.AreEqual(32L, MetricsTestState.FindNamespace(view, SecondNamespace).BytesIn);
			Assert.AreEqual(96L, view.Namespaces.Sum(row => row.BytesIn));
			Assert.AreEqual(
				0L,
				view.Namespaces.Where(row => row.Name == string.Empty).Sum(row => row.BytesIn));
			Assert.AreEqual(96L, store.GetOrAddNode(node.Name).BytesInCounter.GetTotal());

			long firstOut = MetricsTestState.FindNamespace(view, SuiteHelpers.ns).BytesOut;
			long secondOut = MetricsTestState.FindNamespace(view, SecondNamespace).BytesOut;
			Assert.IsTrue(firstOut > 0);
			Assert.IsTrue(secondOut > 0);
			Assert.AreEqual(view.Namespaces.Sum(row => row.BytesOut), firstOut + secondOut);
			Assert.AreEqual(
				0L,
				view.Namespaces.Where(row => row.Name == string.Empty).Sum(row => row.BytesOut));
		}

		[TestMethod]
		public void MetricsBatchRetryDropsResponseRowsOfFailedAttempt()
		{
			using MetricsRecordTestServer server =
				new("BB9METRICSREC01", ResultCode.DEVICE_OVERLOAD);
			server.ResponseRows = request => request == 1 ? [0] : [0, 1];
			using AerospikeClient scripted = MetricsRecordTestServer.CreateClient(
				[SuiteHelpers.ns, SecondNamespace],
				server);
			scripted.EnableMetrics(MetricsRecordTestServer.CreateMetricsPolicy(1));
			Node node = scripted.Cluster.Nodes[0];

			scripted.Get(RetryBatchPolicy(), TwoNamespaceKeys("prorate-retry"));

			// The second response has 8 + 3 x 22 = 74 bytes with equal weights. If the row of the
			// failed attempt counted, the weights would be 44 and 22, and the shares 50 and 24.
			Assert.AreEqual(2, server.RecordRequests);
			NodeMetricsSnapshot view = MetricsTestState.ReadNodes(scripted.Cluster.MetricsStore)[node.Name];
			Assert.AreEqual(37L, MetricsTestState.FindNamespace(view, SecondNamespace).BytesIn);
			Assert.AreEqual(37L, MetricsTestState.FindNamespace(view, SuiteHelpers.ns).BytesIn);
			Assert.AreEqual(74L, view.Namespaces.Sum(row => row.BytesIn));
			Assert.AreEqual(
				0L,
				view.Namespaces.Where(row => row.Name == string.Empty).Sum(row => row.BytesIn));
		}

		[TestMethod]
		public void MetricsBatchSubBatchRetryOnAnotherNodeStartsNewSample()
		{
			ScriptedMetricsClock clock = new();
			// The first request fails the batch. The single-key read that follows fails once too.
			using MetricsRecordTestServer first = new(
				"BB9METRICSREC01",
				ResultCode.DEVICE_OVERLOAD,
				ResultCode.DEVICE_OVERLOAD);
			using MetricsRecordTestServer second = new("BB9METRICSREC02");
			first.OnRecordRequest = _ => clock.Advance(AttemptTime);
			second.OnRecordRequest = _ => clock.Advance(AttemptTime);
			using AerospikeClient scripted = MetricsRecordTestServer.CreateClient(
				[SuiteHelpers.ns],
				first,
				second);
			MetricsPolicy policy = MetricsRecordTestServer.CreateMetricsPolicy(1);
			scripted.EnableMetrics(policy);
			Node firstNode = scripted.Cluster.Nodes.Single(node => node.Name == first.NodeName);
			Node secondNode = scripted.Cluster.Nodes.Single(node => node.Name == second.NodeName);
			MetricsStore store = MetricsRecordTestServer.InstallStore(scripted.Cluster, policy, clock);

			scripted.Get(RetryBatchPolicy(), SameNamespaceKeys("another-node-retry"));

			// The retry moved to the second node. That sub-batch has its own timer.
			Assert.AreEqual(1, first.RecordRequests);
			Assert.AreEqual(1, second.RecordRequests);
			MetricsRecordChecks.AssertOneSample(store, secondNode, SuiteHelpers.ns, row => row.Batch, 30, 60);
			MetricsRecordChecks.AssertNoSample(store, firstNode, SuiteHelpers.ns, row => row.Batch);

			// A single-key retry on the same node times only the last attempt.
			Policy readPolicy = new()
			{
				replica = Replica.MASTER,
				maxRetries = 2,
				sleepBetweenRetries = 0,
				socketTimeout = 3_000,
				totalTimeout = 3_000
			};
			scripted.Get(readPolicy, new Key(SuiteHelpers.ns, SuiteHelpers.set, "single-key-retry"));

			Assert.AreEqual(3, first.RecordRequests);
			MetricsRecordChecks.AssertOneSample(store, firstNode, SuiteHelpers.ns, row => row.Read, 30, 60);
		}

		[TestMethod]
		public void MetricsBatchSubBatchRetryUnsampledRecordsNothingAndReadsNoClock()
		{
			ScriptedMetricsClock clock = new();
			// The first request opens the pooled connection. The batch call then reuses it.
			using MetricsRecordTestServer server =
				new("BB9METRICSREC01", ResultCode.OK, ResultCode.DEVICE_OVERLOAD);
			server.OnRecordRequest = _ => clock.Advance(AttemptTime);
			using AerospikeClient scripted = MetricsRecordTestServer.CreateClient(
				[SuiteHelpers.ns],
				server);
			scripted.Get(RetryBatchPolicy(), [new Key(SuiteHelpers.ns, SuiteHelpers.set, "unsampled-warmup")]);
			MetricsPolicy policy = MetricsRecordTestServer.CreateMetricsPolicy(0);
			scripted.EnableMetrics(policy);
			Node node = scripted.Cluster.Nodes[0];
			MetricsStore store = MetricsRecordTestServer.InstallStore(scripted.Cluster, policy, clock);
			long errorsBefore = node.GetErrorCount();
			int readsBefore = clock.TimestampReads;

			scripted.Get(RetryBatchPolicy(), SameNamespaceKeys("unsampled-retry"));

			Assert.AreEqual(3, server.RecordRequests);
			Assert.AreEqual(readsBefore, clock.TimestampReads);
			MetricsRecordChecks.AssertNoSample(store, node, SuiteHelpers.ns, row => row.Batch);
			Assert.AreEqual(0L, MetricsTestState.ReadCluster(store).Latency.Batch.Buckets.Sum());
			// The always-on node counter still counts the failed attempt.
			Assert.AreEqual(errorsBefore + 1, node.GetErrorCount());
		}

		[TestMethod]
		public void MetricsBlockingSetupFailureDoesNotRecordSuccessLatency()
		{
			client.DisableMetrics();
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			});

			try
			{
				AssertThrows<Exception>(() => client.Exists(null, null));

				MetricsSnapshot failed = client.GetMetricsSnapshot();
				Assert.AreEqual(1L, failed.Cluster.CommandCount);
				Assert.AreEqual(0L, failed.Cluster.Latency.Read.Buckets.Sum());

				client.Exists(
					null,
					new Key(SuiteHelpers.ns, SuiteHelpers.set, "metrics-setup"));

				MetricsSnapshot succeeded = client.GetMetricsSnapshot();
				Assert.AreEqual(2L, succeeded.Cluster.CommandCount);
				Assert.AreEqual(1L, succeeded.Cluster.Latency.Read.Buckets.Sum());
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsCountOnlyRegisterFailureCountsCommandOnly()
		{
			client.DisableMetrics();
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			});
			Node node = client.Cluster.Nodes[0];
			long errors = node.GetErrorCount();

			try
			{
				AssertThrows<AerospikeException>(() =>
					client.RegisterUdfString(
						null,
						"this is not valid lua !!!",
						"metrics-invalid.lua",
						Language.LUA));

				MetricsSnapshot snapshot = client.GetMetricsSnapshot();
				Assert.AreEqual(1L, snapshot.Cluster.CommandCount);
				Assert.AreEqual(0L, snapshot.Cluster.CommandRetries);
				// Info bytes stay in the empty-name namespace row (the released behavior). The
				// register failure adds no error, timeout or latency to any namespace.
				Assert.IsFalse(snapshot.Nodes.Any(item => item.Namespaces.Any(
					ns => ns.Name != string.Empty ||
						ns.Errors != 0 ||
						ns.ClientTimeouts != 0 ||
						ns.ServerTimeouts != 0 ||
						ns.Latency.Read.Buckets.Sum() != 0 ||
						ns.Latency.Write.Buckets.Sum() != 0 ||
						ns.Latency.Batch.Buckets.Sum() != 0 ||
						ns.Latency.Query.Buckets.Sum() != 0)));
				Assert.AreEqual(errors, node.GetErrorCount());
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsRecordSetOwnsNaturalFailureAndDisposalTerminal()
		{
			TestQueryExecutor natural = new();
			using (RecordSet set = new(natural, 4, CancellationToken.None))
			{
				set.Put(RecordSet.END);
				Assert.IsFalse(set.Next());
			}
			Assert.AreEqual(1, natural.SuccessCount);
			Assert.AreEqual(0, natural.AbandonedCount);

			TestQueryExecutor failed = new()
			{
				Failure = new AerospikeException(ResultCode.PARAMETER_ERROR)
			};
			using (RecordSet set = new(failed, 4, CancellationToken.None))
			{
				set.Put(RecordSet.END);
				AssertThrows<AerospikeException>(() => set.Next());
			}
			Assert.AreEqual(1, failed.FailureCount);

			TestQueryExecutor abandoned = new();
			RecordSet abandonedSet = new(abandoned, 4, CancellationToken.None);
			abandonedSet.Close();
			abandonedSet.Dispose();
			Assert.AreEqual(1, abandoned.AbandonedCount);
			Assert.AreEqual(0, abandoned.SuccessCount);

			TestQueryExecutor aggregate = new();
			using (ResultSet set = new(
				aggregate,
				4,
				CancellationToken.None))
			{
				set.Put(ResultSet.END);
				Assert.IsFalse(set.Next());
			}
			Assert.AreEqual(1, aggregate.SuccessCount);
		}

		[TestMethod]
		public void MetricsFrozenSessionRejectsTerminalWrites()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore session = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			MetricsCall handle = session.BeginCommandCall(Latency.LatencyType.WRITE);
			MetricsAttempt attempt = handle.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.WRITE);
			attempt.AddBytes(5, 7);

			session.Freeze();
			attempt.TrySucceed(node);

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(session);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(session);
			Assert.IsTrue(session.Frozen);
			Assert.AreEqual(1L, view.CommandCount);
			Assert.AreEqual(0, viewNodes.Count);
		}

		[TestMethod]
		public void MetricsWriteBeforeFreezeIsKeptAndWriteAfterFreezeIsIgnored()
		{
			MetricsStore session = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom());

			session.AddTimeout(true);
			session.Freeze();
			session.AddTimeout(true);

			Assert.IsTrue(session.Frozen);
			Assert.AreEqual(1L, MetricsTestState.ReadCluster(session).ClientTimeouts);
		}

		[TestMethod]
		public void MetricsReenableStartsNewStoreAndLeavesOldStoreFrozen()
		{
			client.DisableMetrics();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			};
			Cluster cluster = client.Cluster;
			Node node = cluster.Nodes[0];

			client.EnableMetrics(policy);
			MetricsStore first = cluster.MetricsStore;
			Assert.IsFalse(first.Frozen);
			MetricsAttempt held = BeginReadAttempt(
				first.BeginCommandCall(Latency.LatencyType.READ));
			held.AddBytes(5, 6);
			client.DisableMetrics();
			Assert.IsTrue(first.Frozen);

			try
			{
				client.EnableMetrics(policy);
				MetricsStore second = cluster.MetricsStore;

				// A call that holds the first store can never write into the second session.
				Assert.AreNotSame(first, second);
				Assert.IsTrue(first.Frozen);
				Assert.IsFalse(second.Frozen);
				Assert.IsTrue(held.TrySucceed(node));
				NamespaceMetricsSnapshot ns =
					MetricsTestState.ReadNodes(second).TryGetValue(
						node.Name,
						out NodeMetricsSnapshot view)
					? view.Namespaces.FirstOrDefault(row => row.Name == SuiteHelpers.ns)
					: null;
				Assert.IsFalse(ns != null &&
					(ns.BytesIn != 0 || ns.BytesOut != 0 ||
						ns.Latency.Read.Buckets.Sum() != 0));
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsCallInsideListenerDisableIsInFinalSnapshot()
		{
			client.DisableMetrics();
			Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-call-in-disable");
			client.Put(null, key, new Bin("b", 1));
			CallInDisableMetricsListener listener = new(client, key);
			CapturingMetricsExporter finalExport = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1),
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1),
				Listener = listener
			};
			policy.AddExporter(finalExport);
			client.EnableMetrics(policy);

			try
			{
				client.DisableMetrics();

				// No pause step exists: a call made by the listener before the freeze is in the
				// final export payload and in the frozen store.
				Assert.AreEqual(1, listener.Calls);
				Assert.IsNotNull(finalExport.Snapshot);
				Assert.AreEqual(1L, finalExport.Snapshot.Cluster.CommandCount);
				Assert.AreEqual(1L, client.GetMetricsSnapshot().Cluster.CommandCount);
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
			}
		}

		[TestMethod]
		public void MetricsInFlightCommandCompletesAfterOperationalDisable()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			MetricsStore session = new(
				policy,
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				new TestMetricsRandom(0));
			MetricsCall handle = session.BeginCommandCall(Latency.LatencyType.READ);
			MetricsAttempt attempt = BeginReadAttempt(handle);
			attempt.AddBytes(7, 11);

			session.ApplyPolicy(new MetricsPolicy(policy)
			{
				OperationalEnabled = false
			});
			attempt.TrySucceed(node);

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(session);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(session);
			NamespaceMetricsSnapshot ns = GetNamespace(viewNodes, node);
			Assert.AreEqual(1L, view.CommandCount);
			Assert.AreEqual(7L, ns.BytesIn);
			Assert.AreEqual(11L, ns.BytesOut);
			Assert.AreEqual(1L, ns.Latency.Read.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsInFlightConnectionsCompleteAfterOperationalDisable()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			MetricsStore session = new(
				policy,
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				new TestMetricsRandom());
			Assert.IsTrue(session.TryStartConnection(
				out long successStart,
				out MetricsSettings successConfig));
			ConnectionOpen success = new(
				session,
				successConfig,
				successStart,
				null);
			Assert.IsTrue(session.TryStartConnection(
				out long failureStart,
				out MetricsSettings failureConfig));
			ConnectionOpen failure = new(
				session,
				failureConfig,
				failureStart,
				null);

			session.ApplyPolicy(new MetricsPolicy(policy)
			{
				OperationalEnabled = false
			});
			success.Succeed(node);
			failure.Fail(ConnectionFailurePhase.Auth);

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(session);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(session);
			Assert.AreEqual(1L, view.ConnectionsOpened);
			Assert.AreEqual(1L, view.Validation.OpenFailures);
			Assert.AreEqual(1L, view.Validation.AuthFailures);
			Assert.AreEqual(
				1L,
				viewNodes[node.Name].Latency.Connection.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsInFlightRecoveryCompletesAfterOperationalDisable()
		{
			MetricsPolicy policy = CreateInternalPolicy();
			MetricsStore session = new(
				policy,
				new TestMetricsClock(),
				new TestMetricsRandom());
			session.AddRecoverEnqueued();

			session.ApplyPolicy(new MetricsPolicy(policy)
			{
				OperationalEnabled = false
			});
			session.AddRecoverCompleted();

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(session);
			Assert.AreEqual(1L, view.RecoverEnqueued);
			Assert.AreEqual(1L, view.RecoverCompleted);
		}

		[TestMethod]
		public void MetricsInFlightTendCompletesAfterOperationalDisable()
		{
			MetricsPolicy policy = CreateInternalPolicy();
			MetricsStore session = new(
				policy,
				new TestMetricsClock { ElapsedNanoseconds = 1_000_000 },
				new TestMetricsRandom());
			long startTimestamp = session.StartTend();

			session.ApplyPolicy(new MetricsPolicy(policy)
			{
				OperationalEnabled = false
			});
			session.CompleteTend(startTimestamp, 0);

			Assert.AreEqual(1L, MetricsTestState.ReadCluster(session).TendDuration.Sum());
		}

		[TestMethod]
		public void MetricsRemovedNodeRetainsCollectedHistory()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore session = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom());
			session.AddConnectionOpened(node);
			session.RetireNode(new NodeMetricsSnapshot(
				node.Name,
				node.address.Address.ToString(),
				node.address.Port,
				node.GetErrorRate(),
				null,
				null,
				null));

			Assert.AreEqual(0, MetricsTestState.ReadNodes(session).Count);
			DepartedEntry departed =
				session.CaptureDepartures().Nodes.Single();
			Assert.AreEqual(node.Name, departed.Name);
			Assert.AreEqual(
				1L,
				MetricsTestState.ReadDeparted(session, departed).Connections.Opened);
		}

		[TestMethod]
		public void MetricsNodeNameContinuesCumulativeAfterRejoin()
		{
			MetricsStore store = new(CreateInternalPolicy());

			NodeMetrics first = store.GetOrAddNode("N1");
			first.AddOpened();
			store.RetireNode(MetricsTestState.Runtime("N1"));
			NodeMetrics second = store.GetOrAddNode("N1");
			second.AddOpened();
			first.AddClosed();

			// The first object is retired: the late close is ignored (Q1). The rejoined
			// object continues the counts of the first (Q3).
			NodeMetricsSnapshot active = MetricsTestState.ReadNodes(store)["N1"];
			Assert.AreNotSame(first, second);
			Assert.AreEqual(2L, active.Connections.Opened);
			Assert.AreEqual(0L, active.Connections.Closed);

			store.RetireNode(MetricsTestState.Runtime("N1"));
			NodeMetricsSnapshot departed = MetricsTestState.ReadDeparted(
				store,
				store.CaptureDepartures().Nodes.Single());
			Assert.AreEqual(2L, departed.Connections.Opened);
			Assert.AreEqual(0L, departed.Connections.Closed);
		}

		[TestMethod]
		public void MetricsAdmissionAndCloseUseThePrivateObjectOnce()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node template = cluster.Nodes[0];

			// R4-1: admission and Close() race for the private object. Exactly one of them
			// gets it, so the open failure is either in the node metrics or in validation.
			for (int i = 0; i < 200; i++)
			{
				Node node = CreateLifecycleNode(cluster, template, "metrics-race-" + i);
				cluster.StartConnectionMetrics(node).Fail(ConnectionFailurePhase.Open);
				long validationBefore = MetricsTestState.ReadCluster(store).Validation.OpenFailures;
				using ManualResetEventSlim start = new(false);
				Task admit = Task.Run(() =>
				{
					start.Wait();
					store.AdmitNode(node);
				});
				Task close = Task.Run(() =>
				{
					start.Wait();
					node.Close();
				});
				start.Set();
				Task.WaitAll(admit, close);

				long inNode = store.GetOrAddNode(node.Name).Snapshot(
					MetricsTestState.Runtime(node.Name),
					store.Settings.Shape,
					true).Connections.OpenFailures;
				long inValidation = MetricsTestState.ReadCluster(store).Validation.OpenFailures - validationBefore;
				Assert.AreEqual(1L, inNode + inValidation, "iteration " + i);
			}
		}

		[TestMethod]
		public void MetricsRecordNotFoundCommitsSuccessEquivalentData()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore session = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			MetricsCall handle = session.BeginCommandCall(Latency.LatencyType.READ);
			MetricsAttempt attempt = BeginReadAttempt(handle);
			attempt.AddBytes(11, 13);
			attempt.TryFail(
				node,
				new AerospikeException(ResultCode.KEY_NOT_FOUND_ERROR),
				false);

			NamespaceMetricsSnapshot ns = GetNamespace(session, node);
			Assert.AreEqual(11L, ns.BytesIn);
			Assert.AreEqual(13L, ns.BytesOut);
			Assert.AreEqual(0L, ns.Errors);
			Assert.AreEqual(1L, ns.Latency.Read.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsBatchNodeOnlyAttributesHomogeneousNamespace()
		{
			Node node = client.Cluster.Nodes[0];
			Key[] homogeneous =
			[
				new Key(SuiteHelpers.ns, SuiteHelpers.set, 1),
				new Key(SuiteHelpers.ns, SuiteHelpers.set, 2)
			];
			Key[] mixed =
			[
				new Key(SuiteHelpers.ns, SuiteHelpers.set, 1),
				new Key(SuiteHelpers.ns + "-other", SuiteHelpers.set, 2)
			];

			Assert.AreEqual(SuiteHelpers.ns, new BatchNode(node, homogeneous).ns);
			Assert.IsNull(new BatchNode(node, mixed).ns);
		}

		[TestMethod]
		public void MetricsBatchNodeReleasedOverloadsHaveNoMetricsNamespace()
		{
			Node node = client.Cluster.Nodes[0];

			// Released constructor and AddKey: the namespace is unknown, so no metrics row.
			BatchNode unknown = new(node, 4, 0);
			unknown.AddKey(1);
			Assert.IsNull(unknown.ns);
			Assert.AreEqual(0, unknown.MetricsNamespaces.Count);

			// Known namespace, then a key of unknown namespace: the node is not homogeneous,
			// and only the known namespace gets a row.
			BatchNode known = new(node, 4, 0, SuiteHelpers.ns);
			Assert.AreEqual(SuiteHelpers.ns, known.ns);
			CollectionAssert.AreEqual(
				new[] { SuiteHelpers.ns },
				known.MetricsNamespaces.ToArray());
			known.AddKey(1);
			Assert.IsNull(known.ns);
			CollectionAssert.AreEqual(
				new[] { SuiteHelpers.ns },
				known.MetricsNamespaces.ToArray());
		}

		[TestMethod]
		public void MetricsReadViewsAreImmutable()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsStore first = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			BeginReadAttempt(first.BeginCommandCall(Latency.LatencyType.READ))
				.TrySucceed(node);
			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(first);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(first);
			NamespaceMetricsSnapshot ns = GetNamespace(viewNodes, node);

			AssertThrows<NotSupportedException>(() =>
				((IList<NamespaceMetricsSnapshot>)viewNodes[node.Name].Namespaces).Add(ns));
			AssertThrows<NotSupportedException>(() =>
				((IList<long>)ns.Latency.Read.Buckets)[0] = 99);
		}

		[TestMethod]
		public void MetricsTierZeroConnectionDoesNotStartOperationalTimer()
		{
			Node node = client.Cluster.Nodes[0];
			TestMetricsClock clock = new();
			MetricsPolicy policy = CreateInternalPolicy();
			policy.OperationalEnabled = false;
			MetricsStore session = new(policy, clock, new TestMetricsRandom());
			ConnectionOpen handle = BeginValidationOpen(session);

			handle.Succeed(node);

			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(session);
			IReadOnlyDictionary<string, NodeMetricsSnapshot> viewNodes =
				MetricsTestState.ReadNodes(session);
			Assert.AreEqual(0, clock.TimestampCallCount);
			Assert.AreEqual(1L, view.ConnectionsOpened);
			Assert.AreEqual(1L, viewNodes[node.Name].Connections.Opened);
			Assert.AreEqual(0, viewNodes[node.Name].Namespaces.Count);
		}

		[TestMethod]
		public void MetricsTierZeroCloseSkipsOperationalReason()
		{
			Node node = client.Cluster.Nodes[0];
			MetricsPolicy policy = CreateInternalPolicy();
			policy.OperationalEnabled = false;
			MetricsStore session = new(
				policy,
				new TestMetricsClock(),
				new TestMetricsRandom());

			session.AddConnectionOpened(node);
			session.AddConnectionClosed(node);

			NodeMetricsSnapshot nodeView = MetricsTestState.ReadNodes(session)[node.Name];
			Assert.AreEqual(1L, nodeView.Connections.Opened);
			Assert.AreEqual(1L, nodeView.Connections.Closed);
		}

		[TestMethod]
		public void MetricsTierZeroSkipsCommandCollection()
		{
			MetricsPolicy policy = CreateInternalPolicy();
			policy.OperationalEnabled = false;
			client.EnableMetrics(policy);

			try
			{
				int legacyCommandCount = client.Cluster.GetCommandCount();
				Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-v3-tier-zero-key");
				client.Put(null, key, new Bin("m", 1));
				client.Get(null, key);

				MetricsSnapshot view = client.GetMetricsSnapshot();
				Assert.AreEqual(0L, view.Cluster.CommandCount);
				Assert.AreEqual(2L, view.Usage.ApiBlocking);
				Assert.AreEqual(legacyCommandCount, client.Cluster.GetCommandCount());
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public async Task MetricsCollectsSyncAndAsyncPointCommands()
		{
			MetricsPolicy syncPolicy = CreateInternalPolicy();
			client.EnableMetrics(syncPolicy);

			try
			{
				Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-v3-sync-key");
				client.Put(null, key, new Bin("m", 1));
				client.Get(null, key);

				AssertPointMetrics(
					client.GetMetricsSnapshot(),
					ApiExecutionMode.Blocking);
			}
			finally
			{
				client.DisableMetrics();
			}

			AsyncClient asyncClient = (AsyncClient)SuiteHelpers.asyncClient;
			MetricsPolicy asyncPolicy = CreateInternalPolicy();
			asyncClient.EnableMetrics(asyncPolicy);

			try
			{
				Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-v3-async-key");
				await asyncClient.Put(null, CancellationToken.None, key, new Bin("m", 1));
				await asyncClient.Get(null, CancellationToken.None, key);

				AssertPointMetrics(
					asyncClient.GetMetricsSnapshot(),
					ApiExecutionMode.Deferred);
			}
			finally
			{
				asyncClient.DisableMetrics();
			}
		}

		[TestMethod]
		public async Task MetricsCountsEmptySyncAndAsyncBatchCalls()
		{
			client.EnableMetrics(CreateInternalPolicy());

			try
			{
				client.Get(null, Array.Empty<Key>());

				MetricsSnapshot view = client.GetMetricsSnapshot();
				Assert.AreEqual(1L, view.Cluster.CommandCount);
				Assert.AreEqual(1L, view.Usage.ApiBlocking);
				Assert.IsTrue(view.Nodes.All(node => node.Namespaces.Count == 0));
			}
			finally
			{
				client.DisableMetrics();
			}

			AsyncClient asyncClient = (AsyncClient)SuiteHelpers.asyncClient;
			asyncClient.EnableMetrics(CreateInternalPolicy());

			try
			{
				await asyncClient.Get(null, CancellationToken.None, Array.Empty<Key>());

				MetricsSnapshot view = asyncClient.GetMetricsSnapshot();
				Assert.AreEqual(1L, view.Cluster.CommandCount);
				Assert.AreEqual(1L, view.Usage.ApiDeferred);
				Assert.IsTrue(view.Nodes.All(node => node.Namespaces.Count == 0));
			}
			finally
			{
				asyncClient.DisableMetrics();
			}
		}

		[TestMethod]
		public async Task MetricsAsyncBatchExpectedMissIsNotPartialFailure()
		{
			AsyncClient asyncClient = (AsyncClient)SuiteHelpers.asyncClient;
			asyncClient.EnableMetrics(CreateInternalPolicy());

			try
			{
				Key key = new(
					SuiteHelpers.ns,
					SuiteHelpers.set,
					$"metrics-v3-missing-{Guid.NewGuid():N}");
				Key[] keys = [key];

				Record[] records = await asyncClient.Get(
					null,
					CancellationToken.None,
					keys);
				bool[] exists = await asyncClient.Exists(
					null,
					CancellationToken.None,
					keys);

				Assert.IsNull(records[0]);
				Assert.IsFalse(exists[0]);
				Assert.AreEqual(
					0L,
					asyncClient.GetMetricsSnapshot().Cluster.BatchPartialFailures);
			}
			finally
			{
				asyncClient.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsPolicyRejectsInvalidSamplerAtomically()
		{
			MetricsPolicy policy = new()
			{
				Listener = new CapturingMetricsListener(),
				Sampler = new MetricsSampler
				{
					Range = 0,
					Threshold = 0
				}
			};

			AssertThrows<AerospikeException>(() => client.EnableMetrics(policy));
			Assert.IsFalse(client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void MetricsListenerEnableFailureRestoresPreviousSession()
		{
			CapturingMetricsListener listener = new();
			MetricsPolicy policy = new() { Listener = listener };
			client.EnableMetrics(policy);

			try
			{
				AssertThrows<InvalidOperationException>(() =>
					client.EnableMetrics(new MetricsPolicy { Listener = new FailingMetricsListener() }));
				Assert.IsTrue(client.Cluster.MetricsEnabled);
				Assert.AreSame(listener, client.Cluster.MetricsPolicy.Listener);
				Assert.AreEqual(2, listener.EnableCount);
				Assert.AreEqual(1, listener.DisableCount);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsListenerEnableFailureCleansCandidate()
		{
			CapturingMetricsListener previous = new();
			FailingMetricsListener candidate = new();
			client.EnableMetrics(new MetricsPolicy { Listener = previous });

			try
			{
				AssertThrows<InvalidOperationException>(() =>
					client.EnableMetrics(new MetricsPolicy { Listener = candidate }));
				Assert.AreEqual(1, candidate.DisableCount);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsListenerDisableFailureRestoresPreviousSession()
		{
			FailingDisableOnceMetricsListener listener = new();
			client.EnableMetrics(new MetricsPolicy { Listener = listener });

			try
			{
				Key first = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-disable-rollback-1");
				Key second = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-disable-rollback-2");

				client.Put(null, first, new Bin("m", 1));
				AssertThrows<InvalidOperationException>(() => client.DisableMetrics());

				Assert.IsTrue(client.Cluster.MetricsEnabled);
				Assert.IsTrue(client.GetMetricsSnapshot().MetricsEnabled);

				client.Put(null, second, new Bin("m", 2));
				Assert.AreEqual(2L, client.GetMetricsSnapshot().Cluster.CommandCount);
			}
			finally
			{
				if (client.Cluster.MetricsEnabled)
				{
					client.DisableMetrics();
				}
			}
			Assert.IsFalse(client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void MetricsListenerCallbacks()
		{
			CapturingMetricsListener listener = new();
			MetricsPolicy policy = new()
			{
				Listener = listener,
				Interval = 1
			};

			client.EnableMetrics(policy);
			try
			{
				Assert.IsTrue(client.Cluster.MetricsEnabled);
				Assert.IsTrue(listener.EnableCount >= 1);

				Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-listener-key");
				client.Put(null, key, new Bin("m", 1));
				client.Get(null, key);

				WaitForSnapshots(listener, minCount: 1);
			}
			finally
			{
				client.DisableMetrics();
			}

			Assert.IsTrue(listener.DisableCount >= 1);
			Assert.IsFalse(client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void MetricsWriterWritesFile()
		{
			string reportDir = Path.Combine(Path.GetTempPath(), $"as-metrics-writer-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);

			try
			{
				MetricsPolicy policy = new()
				{
					ReportDir = reportDir,
					Interval = 1
				};

				client.EnableMetrics(policy);
				try
				{
					Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-writer-key");
					client.Put(null, key, new Bin("m", 1));
					client.Get(null, key);

					Util.Sleep(2500);
				}
				finally
				{
					client.DisableMetrics();
				}

				string[] files = Directory.GetFiles(reportDir, "metrics-*.log");
				Assert.IsTrue(files.Length > 0, "Expected at least one metrics log file");

				string content = File.ReadAllText(files[0]);
				Assert.IsTrue(content.Contains("header(2)"), "Metrics file should contain header");
				Assert.IsTrue(content.Contains("cluster["), "Metrics file should contain cluster snapshot");
			}
			finally
			{
				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsWriterRestartDoesNotTruncateSameTimestampFile()
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-writer-restart-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);
			MetricsPolicy policy = new()
			{
				ReportDir = reportDir,
				Interval = 1
			};

			try
			{
				client.EnableMetrics(policy);
				client.DisableMetrics();
				client.EnableMetrics(policy);
				client.DisableMetrics();

				string[] files = Directory.GetFiles(reportDir, "metrics-*.log");
				Assert.AreEqual(2, files.Length);

				foreach (string file in files)
				{
					Assert.IsTrue(File.ReadAllText(file).Contains("header(2)"));
				}
			}
			finally
			{
				if (client.Cluster.MetricsEnabled)
				{
					client.DisableMetrics();
				}
				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void ConfigIgnoresEnableMetricsWhenSectionHasNoSwitch()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.GoodConfigYaml);
			AerospikeClient configClient = scope.Client;

			CapturingMetricsListener listener = new();
			MetricsPolicy policy = new()
			{
				Listener = listener,
				Interval = 1
			};

			configClient.EnableMetrics(policy);

			Assert.IsFalse(configClient.Cluster.MetricsEnabled);
			Assert.AreEqual(0, listener.EnableCount);
		}

		[TestMethod]
		public void ConfigRejectsManualEnableWhenDisabledInYaml()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.MetricsDisabledYaml);
			AerospikeClient configClient = scope.Client;

			CapturingMetricsListener listener = new();
			configClient.EnableMetrics(new MetricsPolicy { Listener = listener, Interval = 1 });

			Assert.IsFalse(configClient.Cluster.MetricsEnabled);
			Assert.AreEqual(0, listener.EnableCount);
		}

		[TestMethod]
		public void GetClusterStatsWithMetricsEnabled()
		{
			CapturingMetricsListener listener = new();
			client.EnableMetrics(new MetricsPolicy { Listener = listener, Interval = 1 });
			try
			{
				Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-stats-key");
				client.Put(null, key, new Bin("m", 1));
				client.Get(null, key);

				ClusterStats stats = client.GetClusterStats();
				Assert.IsNotNull(stats);
				Assert.IsTrue(stats.nodes.Length > 0);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void NodeCountersCountFailuresWithMetricsNeverEnabled()
		{
			using AerospikeClient fresh = new(
				ConfigClientScope.CreateClientPolicy(),
				SuiteHelpers.hosts);
			Assert.IsFalse(fresh.Cluster.MetricsEnabled);
			Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "node-counter-never-enabled");
			fresh.Put(null, key, new Bin("b", 1));
			long errors = SumNodeErrors(fresh);
			long namespaceErrors = fresh.Cluster.Nodes.Sum(
				node => node.GetErrorCountByNS(SuiteHelpers.ns));
			long statsErrors = fresh.GetClusterStats().nodes.Sum(stat => stat.ErrorCount);

			ExpectGenerationError(fresh, key);

			Assert.AreEqual(errors + SyncServerResultErrors, SumNodeErrors(fresh));
			Assert.AreEqual(
				namespaceErrors + SyncServerResultErrors,
				fresh.Cluster.Nodes.Sum(node => node.GetErrorCountByNS(SuiteHelpers.ns)));
			Assert.AreEqual(
				statsErrors + SyncServerResultErrors,
				fresh.GetClusterStats().nodes.Sum(stat => stat.ErrorCount));
			Assert.IsFalse(fresh.Cluster.MetricsEnabled);
			fresh.Delete(null, key);
		}

		[TestMethod]
		public void NodeCountersAreIndependentOfSampler()
		{
			client.DisableMetrics();
			Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "node-counter-sampler");
			client.Put(null, key, new Bin("b", 1));
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(0)
			});

			try
			{
				long errors = SumNodeErrors(client);

				ExpectGenerationError(client, key);

				Assert.AreEqual(errors + SyncServerResultErrors, SumNodeErrors(client));
				// The failed call was not sampled: the store has no error for the namespace.
				Assert.AreEqual(0L, StoreNamespaceErrors(client.GetMetricsSnapshot()));
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
			}

			// The timeout and key busy counters follow the same rule.
			foreach (int resultCode in new[] { ResultCode.TIMEOUT, ResultCode.KEY_BUSY })
			{
				using MetricsInfoTestServer server =
					new(ScriptedInfo("metrics-expected-cluster"));
				using AerospikeClient scripted = CreateRecordClient(server, resultCode);
				scripted.EnableMetrics(new MetricsPolicy
				{
					Exporter = MetricsExporterMode.None,
					OperationalEnabled = true,
					Sampler = MetricsSampler.FromProbability(0)
				});
				Node node = scripted.Cluster.Nodes[0];

				FailScriptedWrite(scripted, "node-counter-sampler-scripted");

				Assert.AreEqual(1, server.RecordRequests);
				Assert.AreEqual(
					resultCode == ResultCode.TIMEOUT ? 1L : 0L,
					node.GetTimeoutCount());
				Assert.AreEqual(
					resultCode == ResultCode.KEY_BUSY ? 1L : 0L,
					node.GetKeyBusyCount());
				MetricsSnapshot unsampled = scripted.GetMetricsSnapshot();
				Assert.AreEqual(0L, StoreNamespaceErrors(unsampled));
				Assert.AreEqual(
					0L,
					unsampled.Nodes.SelectMany(item => item.Namespaces)
						.Where(item => item.Name == SuiteHelpers.ns)
						.Sum(item => item.ClientTimeouts + item.ServerTimeouts + item.KeyBusy));
			}
		}

		private static long StoreNamespaceErrors(MetricsSnapshot snapshot)
		{
			return snapshot.Nodes.SelectMany(item => item.Namespaces)
				.Where(item => item.Name == SuiteHelpers.ns)
				.Sum(item => item.Errors);
		}

		[TestMethod]
		public void NodeCountersCountFatalSyncExceptionOnce()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateRecordClient(server, ResultCode.OK);
			Node node = scripted.Cluster.Nodes[0];
			FatalWriteCommand command = new(
				scripted.Cluster,
				new WritePolicy { maxRetries = 0, socketTimeout = 3_000, totalTimeout = 3_000 },
				new Key(SuiteHelpers.ns, SuiteHelpers.set, "node-fatal-sync"));

			AssertThrows<InvalidOperationException>(() => command.Execute());

			// The server request count is not asserted: the command closes the connection
			// before the server counts the request.
			// Close of the connection after a fatal exception adds one to the circuit-breaker
			// count (Node.CloseConnectionOnError). The fix does not change it.
			Assert.AreEqual(1, node.GetErrorRate());
			Assert.AreEqual(0L, node.GetTimeoutCount());
			Assert.AreEqual(0L, node.GetKeyBusyCount());
			Assert.AreEqual(1L, node.GetErrorCount());
			Assert.AreEqual(1L, node.GetErrorCountByNS(SuiteHelpers.ns));
		}

		[TestMethod]
		public void NodeErrorRateAndRetryableCountsAreUnchangedByErrorFix()
		{
			// The circuit-breaker count (IncrErrorRate) counts only retryable server results.
			// A non-retryable result does not change it. The fix removes only an AddError call.
			foreach ((int resultCode, int errorRate, long errors, long timeouts, long keyBusy) in
				new[]
				{
					(ResultCode.GENERATION_ERROR, 0, 1L, 0L, 0L),
					(ResultCode.DEVICE_OVERLOAD, 1, 1L, 0L, 0L),
					(ResultCode.TIMEOUT, 1, 0L, 1L, 0L),
					(ResultCode.KEY_BUSY, 1, 0L, 0L, 1L)
				})
			{
				using MetricsInfoTestServer server =
					new(ScriptedInfo("metrics-expected-cluster"));
				using AerospikeClient scripted = CreateRecordClient(server, resultCode);
				Node node = scripted.Cluster.Nodes[0];

				FailScriptedWrite(scripted, "node-error-rate-" + resultCode);

				string label = "result " + resultCode;
				Assert.AreEqual(errorRate, node.GetErrorRate(), label);
				Assert.AreEqual(timeouts, node.GetTimeoutCount(), label);
				Assert.AreEqual(keyBusy, node.GetKeyBusyCount(), label);
				Assert.AreEqual(errors, node.GetErrorCount(), label);
			}
		}

		private sealed class FatalWriteCommand : SyncWriteCommand
		{
			internal FatalWriteCommand(Cluster cluster, WritePolicy policy, Key key)
				: base(cluster, policy, key)
			{
			}

			protected internal override void WriteBuffer()
			{
				SetWrite(writePolicy, Operation.Type.WRITE, key, [new Bin("b", 1)]);
			}

			protected internal override void ParseResult(Node node, Connection conn)
			{
				throw new InvalidOperationException("Fatal test exception");
			}
		}

		[TestMethod]
		public void NodeKeyBusyCountsMatchStageForSync()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted =
				CreateRecordClient(server, ResultCode.KEY_BUSY);
			Node node = scripted.Cluster.Nodes[0];

			FailScriptedWrite(scripted, "node-key-busy-sync");

			// The sync mapping: a key busy result adds one key busy count and no error.
			Assert.AreEqual(1, server.RecordRequests);
			Assert.AreEqual(1L, node.GetKeyBusyCount());
			Assert.AreEqual(1L, node.GetKeyBusyCountByNS(SuiteHelpers.ns));
			Assert.AreEqual(0L, node.GetErrorCount());
			Assert.AreEqual(0L, node.GetTimeoutCount());

			scripted.EnableMetrics(ScriptedMetricsPolicy());
			NamespaceMetricsSnapshot ns = scripted.GetMetricsSnapshot().FileNodes
				.Single()
				.Namespaces
				.SingleOrDefault(item => item.Name == SuiteHelpers.ns);
			Assert.IsNull(ns, "A namespace with only failed calls has no file row.");
			MetricsNamespaceFile file = scripted.GetMetricsSnapshot().FileNodes
				.Single()
				.FileNamespaces[SuiteHelpers.ns];
			Assert.AreEqual(1L, file.KeyBusy);
			Assert.AreEqual(0L, file.Errors);
		}

		[TestMethod]
		public void MetricsFileAppIdAndLabelsFollowReleasedRules()
		{
			using MetricsInfoTestServer first =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient withoutAppId = CreateScriptedClient(first);
			withoutAppId.EnableMetrics(ScriptedMetricsPolicy());
			MetricsSnapshot none = withoutAppId.GetMetricsSnapshot();

			// No app id and no user: the file field is empty. The public value stays "not-set".
			Assert.AreEqual(string.Empty, none.File.AppId);
			Assert.AreEqual("not-set", none.AppId);

			using MetricsInfoTestServer second =
				new(ScriptedInfo("metrics-expected-cluster"));
			ClientPolicy policy = new()
			{
				clusterName = "metrics-expected-cluster",
				AppId = "released-app",
				failIfNotConnected = false,
				tendInterval = 5_000,
				timeout = 5_000
			};
			using AerospikeClient withAppId = new(policy, new Host("127.0.0.1", second.Port));
			withAppId.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				labels = new Dictionary<string, string>()
			});
			MetricsSnapshot named = withAppId.GetMetricsSnapshot();

			Assert.AreEqual("released-app", named.File.AppId);
			Assert.AreEqual(0, named.Labels.Count);

			// An empty, non-null label dictionary writes an empty label field (E4). Stage wrote a
			// malformed "]" for it.
			StringAssert.StartsWith(
				ExportClusterLine(named),
				" cluster[metrics-expected-cluster,c#," + named.ClientVersion + ",released-app,,");

			// A user and no app id: the file field and the public value are the user name.
			using MetricsInfoTestServer third =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient withUser = CreateScriptedClient(third);
			typeof(Cluster).GetField(
				"user",
				BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public)
				.SetValue(withUser.Cluster, System.Text.Encoding.UTF8.GetBytes("reader"));
			withUser.EnableMetrics(ScriptedMetricsPolicy());
			MetricsSnapshot user = withUser.GetMetricsSnapshot();

			Assert.AreEqual("reader", user.File.AppId);
			Assert.AreEqual("reader", user.AppId);

			// A null cluster name is an empty string in the file and the snapshot.
			using MetricsInfoTestServer fourth =
				new(ScriptedInfo("metrics-expected-cluster"));
			ClientPolicy noName = new()
			{
				failIfNotConnected = false,
				tendInterval = 5_000,
				timeout = 5_000
			};
			using AerospikeClient withoutName = new(noName, new Host("127.0.0.1", fourth.Port));
			withoutName.EnableMetrics(ScriptedMetricsPolicy());
			MetricsSnapshot unnamed = withoutName.GetMetricsSnapshot();

			Assert.AreEqual(string.Empty, unnamed.ClusterName);
			StringAssert.StartsWith(
				ExportClusterLine(unnamed),
				" cluster[,c#," + unnamed.ClientVersion + ",");
		}

		private static string ExportClusterLine(MetricsSnapshot snapshot)
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-cluster-line-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);

			try
			{
				using (MetricsWriter writer = new(reportDir))
				{
					writer.Export(snapshot);
				}
				string line = File.ReadAllLines(
					Directory.GetFiles(reportDir, "metrics-*.log").Single())[1];
				return line[19..];
			}
			finally
			{
				Directory.Delete(reportDir, true);
			}
		}

		/// <summary>
		/// A non-retryable server result adds one error. The released sync code added two
		/// (inner and outer catch of <c>SyncCommand.ExecuteCommand</c>); 2D-fix counts one,
		/// as the async path does.
		/// </summary>
		private const long SyncServerResultErrors = 1;

		private static long SumNodeErrors(IAerospikeClient target)
		{
			return target.Cluster.Nodes.Sum(node => node.GetErrorCount());
		}

		/// <summary>
		/// A write with a wrong generation reaches the node and fails with
		/// <see cref="ResultCode.GENERATION_ERROR"/>. The server answers it, so it is not retried.
		/// </summary>
		private static void ExpectGenerationError(IAerospikeClient target, Key key)
		{
			WritePolicy writePolicy = new()
			{
				generationPolicy = GenerationPolicy.EXPECT_GEN_EQUAL,
				generation = 100_000,
				maxRetries = 0
			};
			AerospikeException failure = null;

			try
			{
				target.Put(writePolicy, key, new Bin("b", 2));
			}
			catch (AerospikeException ae)
			{
				failure = ae;
			}

			Assert.IsNotNull(failure);
			Assert.AreEqual(ResultCode.GENERATION_ERROR, failure.Result);
		}

		private static void FailScriptedWrite(AerospikeClient target, string keyName)
		{
			WritePolicy writePolicy = new()
			{
				maxRetries = 0,
				socketTimeout = 3_000,
				totalTimeout = 3_000
			};

			AssertThrows<AerospikeException>(() => target.Put(
				writePolicy,
				new Key(SuiteHelpers.ns, SuiteHelpers.set, keyName),
				new Bin("b", 1)));
		}

		/// <summary>
		/// Scripted client whose only node answers every record request with the result code.
		/// The partition map sends every partition of the test namespace to that node.
		/// </summary>
		private static AerospikeClient CreateRecordClient(
			MetricsInfoTestServer server,
			int resultCode)
		{
			server.RecordResultCode = resultCode;
			AerospikeClient scripted = CreateScriptedClient(server);
			Cluster cluster = scripted.Cluster;
			Assert.AreEqual(1, cluster.Nodes.Length);
			Partitions partitions = new(Node.PARTITIONS, 1, false);

			for (int i = 0; i < Node.PARTITIONS; i++)
			{
				partitions.replicas[0][i] = cluster.Nodes[0];
			}
			cluster.partitionMap = new Dictionary<string, Partitions>
			{
				[SuiteHelpers.ns] = partitions
			};
			return scripted;
		}

		[TestMethod]
		public void ClusterStatsRemainAlwaysOnAcrossMetricsLifecycle()
		{
			client.DisableMetrics();
			Cluster cluster = client.Cluster;
			Node node = cluster.Nodes[0];
			long errors = node.GetErrorCount();
			long timeouts = node.GetTimeoutCount();
			long keyBusy = node.GetKeyBusyCount();

			RecordNodeFailure(node, ResultCode.PARAMETER_ERROR);

			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				Sampler = MetricsSampler.FromProbability(0)
			});
			try
			{
				RecordNodeFailure(node, ResultCode.KEY_BUSY);
			}
			finally
			{
				client.DisableMetrics();
			}

			RecordNodeFailure(node, ResultCode.TIMEOUT);

			NodeStats stats = client.GetClusterStats().nodes.Single(
				stat => ReferenceEquals(stat.node, node));
			Assert.AreEqual(errors + 2, stats.ErrorCount);
			Assert.AreEqual(timeouts + 1, stats.TimeoutCount);
			Assert.AreEqual(keyBusy + 1, stats.KeyBusyCount);
		}

		[TestMethod]
		public void MetricsLifecycleRejectsStaleCompletionsAfterReenable()
		{
			client.DisableMetrics();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			};
			client.EnableMetrics(policy);
			Cluster cluster = client.Cluster;
			Node node = cluster.Nodes[0];
			long errors = node.GetErrorCount();
			ApiMetricsCall call = cluster.BeginApiMetrics(
				MetricsOperation.Read,
				ApiExecutionMode.Blocking);
			MetricsCall context = cluster.CaptureMetricsCall();
			MetricsAttempt success = BeginReadAttempt(context);
			MetricsAttempt failure = BeginReadAttempt(context);
			ConnectionOpen connection =
				cluster.StartConnectionMetrics(node);

			client.DisableMetrics();
			client.EnableMetrics(policy);

			success.AddBytes(41, 43);
			Assert.IsTrue(success.TrySucceed(node));
			Assert.IsTrue(failure.TryFail(
				node,
				new AerospikeException(ResultCode.PARAMETER_ERROR),
				false));
			connection.Succeed(node);
			call.Dispose();

			MetricsSnapshot snapshot = client.GetMetricsSnapshot();
			NodeMetricsSnapshot current = snapshot.Nodes.Single(
				item => item.Name == node.Name);
			Assert.AreEqual(0L, snapshot.Cluster.CommandCount);
			Assert.AreEqual(0L, current.Connections.Opened);
			Assert.IsFalse(current.Namespaces.Any(
				item => item.Name == SuiteHelpers.ns));
			Assert.AreEqual(0L, snapshot.Cluster.Latency.Read.Buckets.Sum());
			Assert.AreEqual(errors, node.GetErrorCount());
			client.DisableMetrics();
		}

		private static readonly MethodInfo RemoveNodesMethod = typeof(Cluster).GetMethod(
			"RemoveNodes",
			BindingFlags.Instance | BindingFlags.NonPublic);

		private static readonly MethodInfo AddNodesMethod = typeof(Cluster).GetMethod(
			"AddNodes",
			BindingFlags.Instance | BindingFlags.NonPublic,
			[typeof(Dictionary<string, Node>)]);

		private static void RemoveClusterNode(Cluster cluster, Node node)
		{
			RemoveNodesMethod.Invoke(
				cluster,
				[new HashSet<Node>(ReferenceEqualityComparer.Instance) { node }]);
		}

		private static void AddClusterNode(Cluster cluster, Node node)
		{
			AddNodesMethod.Invoke(
				cluster,
				[new Dictionary<string, Node> { [node.Name] = node }]);
		}

		private static MetricsAttempt BeginLateAttempt(MetricsStore store, string ns)
		{
			return store.BeginCommandCall(Latency.LatencyType.READ).BeginAttempt(
				ns,
				null,
				Latency.LatencyType.READ);
		}

		private static MetricsAttempt BeginReadAttempt(MetricsCall call)
		{
			return call.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.READ);
		}

		private static ConnectionOpen BeginValidationOpen(MetricsStore store)
		{
			return new ConnectionOpen(
				store,
				store.Settings,
				store.StartConnection(),
				null);
		}

		private static void RecordAttempt(
			MetricsAttempt attempt,
			Node node,
			long bytesIn)
		{
			attempt.AddBytes(bytesIn, 0);
			Assert.IsTrue(attempt.TrySucceed(node));
		}

		private static NamespaceMetricsSnapshot FindNamespace(
			NodeMetricsSnapshot node,
			string ns)
		{
			return node.Namespaces.SingleOrDefault(item => item.Name == ns);
		}

		[TestMethod]
		public void MetricsLateAttemptAfterRemovalIsNotExported()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node node = cluster.Nodes[0];
			MetricsAttempt inFlight = BeginLateAttempt(store, "late");
			RecordAttempt(BeginLateAttempt(store, "late"), node, 5);

			RemoveClusterNode(cluster, node);

			NodeMetricsSnapshot before = scripted.GetMetricsSnapshot()
				.NodesDeparted.Single(item => item.Name == node.Name);
			Assert.AreEqual(5L, FindNamespace(before, "late").BytesIn);

			// Q1: a write that arrives after the removal is not exported.
			RecordAttempt(inFlight, node, 7);

			NodeMetricsSnapshot after = scripted.GetMetricsSnapshot()
				.NodesDeparted.Single(item => item.Name == node.Name);
			Assert.AreEqual(5L, FindNamespace(after, "late").BytesIn);
			Assert.AreEqual(
				before.Namespaces.Single(item => item.Name == "late").Latency.Read.Buckets.Sum(),
				after.Namespaces.Single(item => item.Name == "late").Latency.Read.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsLateAttemptAfterRejoinIsNotCounted()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node first = cluster.Nodes[0];
			string name = first.Name;
			MetricsAttempt inFlight = BeginLateAttempt(store, "late");
			RecordAttempt(BeginLateAttempt(store, "late"), first, 5);

			RemoveClusterNode(cluster, first);
			Node second = CreateLifecycleNode(cluster, first, name);
			AddClusterNode(cluster, second);
			RecordAttempt(BeginLateAttempt(store, "late"), second, 11);

			// Q1 and Q3: the rejoined node continues the old count, and the late write of
			// the removed node is not counted.
			RecordAttempt(inFlight, first, 7);

			NodeMetricsSnapshot active = MetricsTestState.ReadNodes(store)[name];
			Assert.AreEqual(16L, active.Namespaces.Single(row => row.Name == "late").BytesIn);
			Assert.AreEqual(2L, active.Namespaces.Single(row => row.Name == "late").Latency.Read.Buckets.Sum());
		}

		[TestMethod]
		public void MetricsNodeRejoinContinuesCountersBeforeAndAfterExport()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node first = cluster.Nodes[0];
			string name = first.Name;
			RecordAttempt(BeginLateAttempt(store, "rejoin"), first, 5);
			first.AddError("rejoin");

			RemoveClusterNode(cluster, first);
			NodeMetricsSnapshot departed = scripted.GetMetricsSnapshot()
				.NodesDeparted.Single(item => item.Name == name);
			Assert.AreEqual(5L, FindNamespace(departed, "rejoin").BytesIn);

			Node second = CreateLifecycleNode(cluster, first, name);
			AddClusterNode(cluster, second);
			Assert.AreEqual(
				0,
				scripted.GetMetricsSnapshot().NodesDeparted.Count(item => item.Name == name),
				"An active node of the same name hides the departed line.");
			RecordAttempt(BeginLateAttempt(store, "rejoin"), second, 11);
			second.AddError("rejoin");
			second.AddError("rejoin");

			Assert.AreEqual(16L, MetricsTestState.ReadNodes(store)[name].Namespaces.Single(row => row.Name == "rejoin").BytesIn);

			// Plan 14.2 item 17: the file row shows restarted errors (the new Node object) and
			// continued bytes (the store).
			NodeMetricsSnapshot row = scripted.GetMetricsSnapshot().FileNodes.Single(item => item.Name == name);
			Assert.AreEqual(2L, row.FileNamespaces["rejoin"].Errors);
			Assert.AreEqual(16L, FindNamespace(row, "rejoin").BytesIn);
		}

		[TestMethod]
		public void MetricsNeverAdmittedNodeCloseMovesFailuresToValidationOnce()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node template = cluster.Nodes[0];
			Node never = CreateLifecycleNode(cluster, template, "metrics-never-admitted");
			ConnectionOpen failed = cluster.StartConnectionMetrics(never);
			failed.Fail(ConnectionFailurePhase.Tls);
			MetricsSnapshot before = scripted.GetMetricsSnapshot();

			never.Close();
			never.Close();

			// D2: the failures of a node that was never admitted move to the validation
			// counters exactly once, and the node name does not appear in the snapshot.
			MetricsSnapshot after = scripted.GetMetricsSnapshot();
			Assert.AreEqual(
				before.Cluster.Validation.OpenFailures + 1,
				after.Cluster.Validation.OpenFailures);
			Assert.AreEqual(
				before.Cluster.Validation.TlsHandshakeFailures + 1,
				after.Cluster.Validation.TlsHandshakeFailures);
			Assert.AreEqual(
				before.Cluster.Validation.AuthFailures,
				after.Cluster.Validation.AuthFailures);
			Assert.IsFalse(after.Nodes.Any(item => item.Name == never.Name));
			Assert.IsFalse(after.NodesDeparted.Any(item => item.Name == never.Name));
			Assert.IsFalse(MetricsTestState.ReadNodes(cluster.MetricsStore).ContainsKey(never.Name));
		}

		[TestMethod]
		public void MetricsLateFailureOfClosedNeverAdmittedNodeCountsAsValidationOnce()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node template = cluster.Nodes[0];
			Node never = CreateLifecycleNode(cluster, template, "metrics-never-admitted-late");
			var open = cluster.StartConnectionMetrics(never);
			var tls = cluster.StartConnectionMetrics(never);
			var auth = cluster.StartConnectionMetrics(never);

			// The node closes first. Its private counts are already moved (none here).
			never.Close();
			MetricsSnapshot before = scripted.GetMetricsSnapshot();

			// D2: a pool connection that was still opening when the node closed fails late.
			// The failure goes to the validation counters once.
			open.Fail(ConnectionFailurePhase.Open);
			tls.Fail(ConnectionFailurePhase.Tls);
			auth.Fail(ConnectionFailurePhase.Auth);
			open.Fail(ConnectionFailurePhase.Open);
			tls.Fail(ConnectionFailurePhase.Tls);

			MetricsSnapshot after = scripted.GetMetricsSnapshot();
			Assert.AreEqual(
				before.Cluster.Validation.OpenFailures + 3,
				after.Cluster.Validation.OpenFailures);
			Assert.AreEqual(
				before.Cluster.Validation.TlsHandshakeFailures + 1,
				after.Cluster.Validation.TlsHandshakeFailures);
			Assert.AreEqual(
				before.Cluster.Validation.AuthFailures + 1,
				after.Cluster.Validation.AuthFailures);
			Assert.IsFalse(after.Nodes.Any(item => item.Name == never.Name));
			Assert.IsFalse(after.NodesDeparted.Any(item => item.Name == never.Name));
		}

		[TestMethod]
		public void MetricsLateFailureOfRemovedAdmittedNodeIsNotCountedAsValidation()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node node = cluster.Nodes[0];
			var late = cluster.StartConnectionMetrics(node);

			RemoveClusterNode(cluster, node);
			MetricsSnapshot before = scripted.GetMetricsSnapshot();
			NodeMetricsSnapshot departedBefore =
				before.NodesDeparted.Single(item => item.Name == node.Name);

			// Q1: the node was admitted, so its late write is ignored and not re-routed.
			late.Fail(ConnectionFailurePhase.Open);

			MetricsSnapshot after = scripted.GetMetricsSnapshot();
			Assert.AreEqual(
				before.Cluster.Validation.OpenFailures,
				after.Cluster.Validation.OpenFailures);
			Assert.AreEqual(
				departedBefore.Connections.OpenFailures,
				after.NodesDeparted.Single(item => item.Name == node.Name)
					.Connections.OpenFailures);
		}

		[TestMethod]
		public void MetricsUnsampledCallIsInert()
		{
			TestMetricsClock clock = new();
			MetricsPolicy policy = CreateInternalPolicy();
			policy.Sampler = new MetricsSampler { Range = 1, Threshold = 0 };
			MetricsStore store = new(policy, clock, new TestMetricsRandom());

			// An unsampled call is the shared object, so it allocates nothing.
			Assert.AreSame(
				MetricsCall.Unsampled,
				store.BeginCall(MetricsOperation.Read, ApiExecutionMode.Blocking));
			long before = GC.GetAllocatedBytesForCurrentThread();

			for (int i = 0; i < 1_000; i++)
			{
				store.BeginCall(MetricsOperation.Read, ApiExecutionMode.Blocking);
			}
			Assert.AreEqual(0L, GC.GetAllocatedBytesForCurrentThread() - before);

			// Every method does nothing and writes no field of the shared object.
			MetricsCall call = MetricsCall.Unsampled;
			FieldInfo[] fields = typeof(MetricsCall).GetFields(
				BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public);
			object[] fieldsBefore = fields.Select(field => field.GetValue(call)).ToArray();

			Assert.IsFalse(call.Sampled);
			Assert.IsNull(call.BeginAttempt(
				SuiteHelpers.ns,
				null,
				Latency.LatencyType.READ));
			call.AddRetry();
			call.AddBatchPartialFailure();
			call.AddQueryRecordsQueued(1);
			call.AddQueryServers(1);
			call.DeferCompletionToIterator();
			call.DeferCompletionToAsyncCommand();
			call.MarkSuccessfulWork();
			call.CompleteSuccess();
			call.CompleteFailure();
			call.CompleteAbandoned();
			call.EndScope();

			CollectionAssert.AreEqual(
				fieldsBefore,
				fields.Select(field => field.GetValue(call)).ToArray());
			ClusterMetricsSnapshot view = MetricsTestState.ReadCluster(store);
			Assert.AreEqual(0L, view.CommandCount);
			Assert.AreEqual(0L, view.CommandRetries);
			Assert.AreEqual(0L, view.BatchPartialFailures);
			Assert.AreEqual(0L, view.QueryAbandoned);
			Assert.AreEqual(0L, view.Latency.Read.Buckets.Sum());
			Assert.AreEqual(0, clock.TimestampCallCount);
		}

		[TestMethod]
		public void MetricsOpenLatencyUsesGivenStartTimestamp()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node node = cluster.Nodes[0];
			ManualMetricsClock clock = new();
			MetricsStore store = new(
				CreateInternalPolicy(),
				clock,
				new TestMetricsRandom());
			MetricsManager manager = (MetricsManager)typeof(Cluster)
				.GetField("metricsManager", BindingFlags.Instance | BindingFlags.NonPublic)
				.GetValue(cluster);
			manager.Store = store;

			// The connect started 80 ms before the validation ends. The stagger wait before
			// that connect is not part of the open.
			long connectStart = clock.GetTimestamp();
			clock.Advance(TimeSpan.FromMilliseconds(80));
			NodeValidator validator = new();
			validator.ValidateAddress(
				cluster,
				System.Net.IPAddress.Loopback,
				null,
				server.Port,
				false,
				0,
				null,
				connectStart);
			Assert.IsNotNull(validator.connectionMetrics);
			validator.connectionMetrics.Succeed(node);

			LatencyBuckets expected = store.Settings.Shape.CreateBuckets();
			expected.AddNanoseconds(80_000_000);
			long[] actual = MetricsTestState.ReadNodes(store)[node.Name].Latency.Connection.Buckets.ToArray();

			Assert.AreEqual(1L, actual.Sum());

			for (int i = 0; i < actual.Length; i++)
			{
				Assert.AreEqual(expected.GetBucket(i), actual[i], "bucket " + i);
			}
		}

		[TestMethod]
		public void MetricsAdmittedNodeCloseDoesNotTransferToValidation()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node node = cluster.Nodes[0];
			cluster.StartConnectionMetrics(node).Fail(ConnectionFailurePhase.Tls);
			MetricsSnapshot before = scripted.GetMetricsSnapshot();

			RemoveClusterNode(cluster, node);

			MetricsSnapshot after = scripted.GetMetricsSnapshot();
			Assert.AreEqual(
				before.Cluster.Validation.OpenFailures,
				after.Cluster.Validation.OpenFailures);
			Assert.AreEqual(
				before.Cluster.Validation.TlsHandshakeFailures,
				after.Cluster.Validation.TlsHandshakeFailures);
			NodeMetricsSnapshot departed =
				after.NodesDeparted.Single(item => item.Name == node.Name);
			Assert.AreEqual(1L, departed.Connections.OpenFailures);
			Assert.AreEqual(1L, departed.Connections.TlsHandshakeFailures);
		}

		[TestMethod]
		public void MetricsValidatePeersDiscardMovesFailuresToValidation()
		{
			Dictionary<string, string> orphanScript = ScriptedInfo("metrics-expected-cluster");
			orphanScript["node"] = "BB9ORPHAN000001";
			orphanScript["peers-clear-std"] = "1,3000,[]";
			Dictionary<string, string> validScript = ScriptedInfo("metrics-expected-cluster");
			validScript["node"] = "BB9VALID0000001";
			validScript["peers-clear-std"] = "1,3000,[[BB9PEER00000001,,[127.0.0.1]]]";
			using MetricsInfoTestServer first =
				new(ScriptedInfo("metrics-expected-cluster"));
			using MetricsInfoTestServer orphan = new(orphanScript);
			using MetricsInfoTestServer valid = new(validScript);
			using AerospikeClient scripted = CreateScriptedClient(first);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Peers peers = new(4);
			NodeValidator validator = new();

			// The first seed has no peers: its node is kept as a suspect fallback.
			Assert.IsNull(validator.SeedNode(cluster, new Host("127.0.0.1", orphan.Port), peers));
			Node fallback = validator.fallback;
			Assert.IsNotNull(fallback);
			cluster.StartConnectionMetrics(fallback).Fail(ConnectionFailurePhase.Auth);
			MetricsSnapshot before = scripted.GetMetricsSnapshot();

			// The next seed has peers: the fallback node is closed and discarded.
			Node accepted = validator.SeedNode(cluster, new Host("127.0.0.1", valid.Port), peers);
			Assert.IsNotNull(accepted);
			Assert.IsNull(validator.fallback);

			try
			{
				MetricsSnapshot after = scripted.GetMetricsSnapshot();
				Assert.AreEqual(
					before.Cluster.Validation.OpenFailures + 1,
					after.Cluster.Validation.OpenFailures);
				Assert.AreEqual(
					before.Cluster.Validation.AuthFailures + 1,
					after.Cluster.Validation.AuthFailures);
				Assert.IsFalse(MetricsTestState.ReadNodes(cluster.MetricsStore).ContainsKey(fallback.Name));
			}
			finally
			{
				accepted.Close();
			}
		}

		[TestMethod]
		public void MetricsNodeDiscardedBeforeAdmissionDoesNotLeakIntoSameName()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node active = cluster.Nodes[0];
			MetricsSnapshot before = scripted.GetMetricsSnapshot();
			NodeMetricsSnapshot activeBefore =
				before.Nodes.Single(item => item.Name == active.Name);

			// A second object with the name of an active node fails before it is admitted.
			Node discarded = CreateLifecycleNode(cluster, active, active.Name);
			cluster.StartConnectionMetrics(discarded).Fail(ConnectionFailurePhase.Open);
			discarded.Close();

			MetricsSnapshot after = scripted.GetMetricsSnapshot();
			NodeMetricsSnapshot activeAfter =
				after.Nodes.Single(item => item.Name == active.Name);
			Assert.AreEqual(
				activeBefore.Connections.OpenFailures,
				activeAfter.Connections.OpenFailures);
			Assert.AreEqual(
				before.Cluster.Validation.OpenFailures + 1,
				after.Cluster.Validation.OpenFailures);
		}

		[TestMethod]
		public void MetricsRemoveAndAddKeepsNodesMapAndArrayConsistent()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node first = cluster.Nodes[0];

			RemoveClusterNode(cluster, first);
			Assert.AreEqual(0, cluster.Nodes.Length);
			Assert.AreEqual(0, cluster.nodesMap.Count);

			Node second = CreateLifecycleNode(cluster, first, first.Name);
			AddClusterNode(cluster, second);

			Assert.AreEqual(1, cluster.Nodes.Length);
			Assert.AreSame(second, cluster.Nodes[0]);
			Assert.AreSame(second, cluster.nodesMap[first.Name]);
			Assert.AreSame(
				cluster.MetricsStore.GetOrAddNode(first.Name),
				second.GetMetrics());
		}

		[TestMethod]
		public void MetricsRemovedNodeIsClosedAndCloseCountersAreInFinalCopy()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node node = cluster.Nodes[0];
			cluster.StartConnectionMetrics(node).Fail(ConnectionFailurePhase.Open);
			// One pooled connection: Close() closes it and counts it.
			node.PutConnection(node.GetConnection(1_000, 0));
			node.AddError(SuiteHelpers.ns);
			Assert.IsTrue(node.Active);

			RemoveClusterNode(cluster, node);

			// N1: Close() runs before the final copy, so what Close() counts is in the copy.
			// The always-on error count must survive Close() and Dispose.
			Assert.IsFalse(node.Active);
			NodeMetricsSnapshot departed = scripted.GetMetricsSnapshot()
				.NodesDeparted.Single(item => item.Name == node.Name);
			Assert.AreEqual(1L, departed.Connections.OpenFailures);
			Assert.IsTrue(departed.Connections.Closed > 0);
			Assert.AreEqual(
				departed.Connections.Opened,
				departed.Connections.Closed);
			Assert.AreEqual(1L, departed.FileNamespaces[SuiteHelpers.ns].Errors);
		}

		[TestMethod]
		public void MetricsFailedPeerHostCountsNodesInvalidOncePerTend()
		{
			int closedPort;
			using (System.Net.Sockets.TcpListener probe = new(System.Net.IPAddress.Loopback, 0))
			{
				probe.Start();
				closedPort = ((System.Net.IPEndPoint)probe.LocalEndpoint).Port;
			}

			// The seed node lists one peer with the same closed host twice. Each tend
			// refreshes the peers again, because the peer is not validated.
			Dictionary<string, string> script = ScriptedInfo("metrics-expected-cluster");
			script["peers-generation"] = "1";
			script["peers-clear-std"] = "1," + closedPort +
				",[[BB9PEER00000001,,[127.0.0.1,127.0.0.1]]]";
			using MetricsInfoTestServer server = new(script);
			using AerospikeClient scripted = CreateScriptedClient(server);
			Cluster cluster = scripted.Cluster;
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			MetricsSnapshot before = scripted.GetMetricsSnapshot();
			int legacyBefore = cluster.InvalidNodeCount;

			TendMethod.Invoke(cluster, new object[] { false });

			// The failed host counts once for the tend, not once per listed address.
			MetricsSnapshot first = scripted.GetMetricsSnapshot();
			Assert.IsTrue(server.Requests.Any(item => item.Contains("peers-clear-std")));
			Assert.AreEqual(before.Cluster.InvalidNodes + 1, first.Cluster.InvalidNodes);
			Assert.AreEqual(legacyBefore + 1, cluster.InvalidNodeCount);
			Assert.AreEqual(1, cluster.Nodes.Length);

			TendMethod.Invoke(cluster, new object[] { false });

			// The next tend counts the host again.
			MetricsSnapshot second = scripted.GetMetricsSnapshot();
			Assert.AreEqual(before.Cluster.InvalidNodes + 2, second.Cluster.InvalidNodes);
			Assert.AreEqual(legacyBefore + 2, cluster.InvalidNodeCount);
			Assert.AreEqual(
				before.File.InvalidNodeCount + 2,
				second.File.InvalidNodeCount);
		}

		private static readonly MethodInfo RemoveNodesInternalMethod = typeof(Cluster).GetMethod(
			"RemoveNodesInternal",
			BindingFlags.Instance | BindingFlags.NonPublic);

		/// <summary>
		/// Remove a node and add its replacement in one publish, as a tend does. The
		/// scripted client has no tend thread, so the peers argument is null.
		/// </summary>
		private static void ReplaceClusterNode(Cluster cluster, Node oldNode, Node newNode)
		{
			RemoveNodesInternalMethod.Invoke(
				cluster,
				[
					new HashSet<Node>(ReferenceEqualityComparer.Instance) { oldNode },
					new Dictionary<string, Node> { [newNode.Name] = newNode },
					null
				]);
		}

		[TestMethod]
		public void MetricsSameTendReplacementRetiresOldNodeAndSeedsNewNode()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node first = cluster.Nodes[0];
			string name = first.Name;
			MetricsAttempt inFlight = BeginLateAttempt(store, "replace");
			RecordAttempt(BeginLateAttempt(store, "replace"), first, 5);

			Node second = CreateLifecycleNode(cluster, first, name);
			ReplaceClusterNode(cluster, first, second);
			Assert.AreSame(second, cluster.Nodes.Single());
			RecordAttempt(BeginLateAttempt(store, "replace"), second, 11);

			// Q1 and Q3: the replacement continues the counters of the old node. A late
			// write of the old node goes to its retired object and is not counted.
			RecordAttempt(inFlight, first, 7);

			Assert.AreNotSame(first.GetMetrics(), second.GetMetrics());
			Assert.IsTrue(first.GetMetrics().Retired);
			NodeMetricsSnapshot active = MetricsTestState.ReadNodes(store)[name];
			Assert.AreEqual(16L, active.Namespaces.Single(row => row.Name == "replace").BytesIn);
			Assert.AreEqual(2L, active.Namespaces.Single(row => row.Name == "replace").Latency.Read.Buckets.Sum());
			Assert.AreEqual(
				0,
				scripted.GetMetricsSnapshot().NodesDeparted.Count(item => item.Name == name),
				"An active node of the same name hides the departed line.");
		}

		[TestMethod]
		public void MetricsRetiredFlagDoesNotSurviveDisableAndReenable()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			Node node = cluster.Nodes[0];
			typeof(Node).GetField("active", BindingFlags.Instance | BindingFlags.NonPublic)
				.SetValue(node, false);

			// Disable retires the inactive node in the first store and marks the node.
			scripted.DisableMetrics();
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			MetricsStore second = cluster.MetricsStore;
			node.GetMetrics().AddOpened();
			Assert.IsTrue(MetricsTestState.ReadNodes(second).ContainsKey(node.Name));

			// The tend removes the node later. The new store gets its departed line and no
			// live entry stays.
			RemoveClusterNode(cluster, node);

			Assert.IsFalse(MetricsTestState.ReadNodes(second).ContainsKey(node.Name));
			Assert.AreEqual(
				1,
				scripted.GetMetricsSnapshot().NodesDeparted.Count(item => item.Name == node.Name));
		}

		[TestMethod]
		public void MetricsWriteOfClosedNeverAdmittedNodeKeepsPendingDepartedLine()
		{
			using MetricsInfoTestServer server =
				new(ScriptedInfo("metrics-expected-cluster"));
			using AerospikeClient scripted = CreateScriptedClient(server);
			scripted.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = scripted.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node first = cluster.Nodes[0];
			string name = first.Name;
			RemoveClusterNode(cluster, first);
			Assert.AreEqual(
				1,
				scripted.GetMetricsSnapshot().NodesDeparted.Count(item => item.Name == name));

			// A node of the same name closes before it is admitted. A late write through the
			// store must not create a live entry or take the pending departed line.
			Node ghost = CreateLifecycleNode(cluster, first, name);
			ghost.Close();
			Assert.IsNull(ghost.GetMetrics());
			RecordAttempt(BeginLateAttempt(store, "ghost"), ghost, 9);

			Assert.IsFalse(MetricsTestState.ReadNodes(store).ContainsKey(name));
			Assert.AreEqual(
				1,
				scripted.GetMetricsSnapshot().NodesDeparted.Count(item => item.Name == name));
		}

		private static readonly MethodInfo TendMethod = typeof(Cluster).GetMethod(
			"Tend",
			BindingFlags.Instance | BindingFlags.NonPublic);

		private static Dictionary<string, string> ScriptedInfo(string clusterName)
		{
			// Server build below 8.1 keeps the validator from sending user-agent.
			return new Dictionary<string, string>(StringComparer.Ordinal)
			{
				["node"] = "BB9METRICS00001",
				["partition-generation"] = "1",
				["build"] = "7.0.0.0",
				["cluster-name"] = clusterName
			};
		}

		private static MetricsPolicy ScriptedMetricsPolicy()
		{
			return new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			};
		}

		/// <summary>
		/// Client seeded only with the scripted server. The construction tend runs
		/// with metrics disabled; the background tend thread is then stopped so
		/// the test drives Tend(false) synchronously.
		/// </summary>
		private static AerospikeClient CreateScriptedClient(
			MetricsInfoTestServer server)
		{
			ClientPolicy policy = new()
			{
				clusterName = "metrics-expected-cluster",
				failIfNotConnected = false,
				tendInterval = 5_000,
				timeout = 5_000
			};
			AerospikeClient scripted = new(
				policy,
				new Host("127.0.0.1", server.Port));
			Cluster cluster = scripted.Cluster;
			Thread tendThread = (Thread)typeof(Cluster).GetField(
				"tendThread",
				BindingFlags.Instance | BindingFlags.NonPublic).GetValue(cluster);

			cluster.tendValid = false;
			cluster.InterruptTendSleep();
			Assert.IsTrue(tendThread.Join(TimeSpan.FromSeconds(30)));
			return scripted;
		}

		private static Node CreateLifecycleNode(
			Cluster cluster,
			Node template,
			string name)
		{
			NodeValidator validator = new()
			{
				name = name,
				primaryHost = template.Host,
				primaryAddress = template.NodeAddress,
				serverVersion = template.serverVersion
			};
			return new Node(cluster, validator);
		}

		private static void RecordNodeFailure(Node node, int resultCode)
		{
			switch (resultCode)
			{
				case ResultCode.KEY_BUSY:
					// The async mapping: a key busy result adds an error and a key busy count.
					node.AddError(SuiteHelpers.ns);
					node.AddKeyBusy(SuiteHelpers.ns);
					break;
				case ResultCode.TIMEOUT:
					node.AddTimeout(SuiteHelpers.ns);
					break;
				default:
					node.AddError(SuiteHelpers.ns);
					break;
			}
		}

		private static void WaitForSnapshots(CapturingMetricsListener listener, int minCount)
		{
			for (int i = 0; i < 30; i++)
			{
				if (listener.SnapshotCount >= minCount)
				{
					return;
				}
				Util.Sleep(500);
			}

			Assert.Fail($"Expected at least {minCount} metrics snapshot(s), received {listener.SnapshotCount}");
		}

		private static MetricsPolicy CreateInternalPolicy()
		{
			return new MetricsPolicy
			{
				Listener = new CapturingMetricsListener(),
				OperationalEnabled = true,
				UsageEnabled = true,
				Sampler = new MetricsSampler()
			};
		}

		private static AsyncCluster GetAsyncCluster()
		{
			FieldInfo field = typeof(AsyncClient).GetField(
				"cluster",
				BindingFlags.Instance | BindingFlags.NonPublic);
			return (AsyncCluster)field.GetValue(SuiteHelpers.asyncClient);
		}

		private static NamespaceMetricsSnapshot GetNamespace(
			IReadOnlyDictionary<string, NodeMetricsSnapshot> nodes,
			Node node)
		{
			return MetricsTestState.FindNamespace(nodes[node.Name], SuiteHelpers.ns);
		}

		private static NamespaceMetricsSnapshot GetNamespace(MetricsStore store, Node node)
		{
			return MetricsTestState.FindNamespace(
				MetricsTestState.ReadNodes(store)[node.Name],
				SuiteHelpers.ns);
		}

		private static void CompleteFailure(
			MetricsStore session,
			Node node,
			AerospikeException exception,
			bool clientTimeout)
		{
			BeginReadAttempt(session.BeginCommandCall(Latency.LatencyType.READ))
				.TryFail(node, exception, clientTimeout);
		}

		private static void AssertPointMetrics(
			MetricsSnapshot view,
			ApiExecutionMode expectedMode)
		{
			Assert.IsNotNull(view);
			Assert.AreEqual(2L, view.Cluster.CommandCount);
			Assert.AreEqual(
				expectedMode == ApiExecutionMode.Blocking ? 2L : 0L,
				view.Usage.ApiBlocking);
			Assert.AreEqual(
				expectedMode == ApiExecutionMode.Deferred ? 2L : 0L,
				view.Usage.ApiDeferred);

			long bytesIn = 0;
			long bytesOut = 0;
			long reads = 0;
			long writes = 0;

			foreach (NodeMetricsSnapshot node in view.Nodes)
			{
				NamespaceMetricsSnapshot ns =
					node.Namespaces.FirstOrDefault(row => row.Name == SuiteHelpers.ns);

				if (ns != null)
				{
					bytesIn += ns.BytesIn;
					bytesOut += ns.BytesOut;
					reads += ns.Latency.Read.Buckets.Sum();
					writes += ns.Latency.Write.Buckets.Sum();
				}
			}

			Assert.IsTrue(bytesIn > 0);
			Assert.IsTrue(bytesOut > 0);
			Assert.AreEqual(1L, reads);
			Assert.AreEqual(1L, writes);
		}

		// Ownership of one metrics call (review comment 4). Each test fixes one rule of
		// the ownership table: who completes the call, and that a second completion is ignored.

		private static MetricsCall BeginOwnershipCall(
			MetricsOperation operation,
			out MetricsStore store)
		{
			store = new(
				CreateInternalPolicy(),
				new TestMetricsClock(),
				new TestMetricsRandom(0));
			MetricsCall call = store.BeginCall(operation, ApiExecutionMode.Blocking);
			Assert.IsTrue(call.Sampled);
			return call;
		}

		private static long CallReadLatencyCount(MetricsStore store) =>
			MetricsTestState.ReadCluster(store).Latency.Read.Buckets.Sum();

		[TestMethod]
		public void MetricsCallCompletesAtMostOnce()
		{
			MetricsCall success = BeginOwnershipCall(
				MetricsOperation.Read,
				out MetricsStore successStore);
			success.CompleteSuccess();
			success.CompleteFailure();
			success.CompleteSuccess();
			Assert.AreEqual(1L, CallReadLatencyCount(successStore));

			MetricsCall failure = BeginOwnershipCall(
				MetricsOperation.Read,
				out MetricsStore failureStore);
			failure.CompleteFailure();
			failure.CompleteSuccess();
			Assert.AreEqual(0L, CallReadLatencyCount(failureStore));
		}

		[TestMethod]
		public void MetricsCallDeferredScopeDoesNotComplete()
		{
			MetricsCall asyncCall = BeginOwnershipCall(
				MetricsOperation.Read,
				out MetricsStore asyncStore);
			asyncCall.DeferCompletionToAsyncCommand();
			asyncCall.MarkSuccessfulWork();
			asyncCall.EndScope();
			Assert.AreEqual(0L, CallReadLatencyCount(asyncStore));
			asyncCall.CompleteSuccess();
			asyncCall.CompleteSuccess();
			Assert.AreEqual(1L, CallReadLatencyCount(asyncStore));

			MetricsCall iterator = BeginOwnershipCall(
				MetricsOperation.Read,
				out MetricsStore iteratorStore);
			iterator.DeferCompletionToIterator();
			iterator.MarkSuccessfulWork();
			iterator.EndScope();
			Assert.AreEqual(0L, CallReadLatencyCount(iteratorStore));
			iterator.CompleteSuccess();
			Assert.AreEqual(1L, CallReadLatencyCount(iteratorStore));
		}

		[TestMethod]
		public void MetricsCallScopeWithoutWorkIsFailure()
		{
			MetricsCall failed = BeginOwnershipCall(
				MetricsOperation.Read,
				out MetricsStore failedStore);
			failed.EndScope();
			failed.CompleteSuccess();
			Assert.AreEqual(0L, CallReadLatencyCount(failedStore));

			MetricsCall worked = BeginOwnershipCall(
				MetricsOperation.Read,
				out MetricsStore workedStore);
			worked.MarkSuccessfulWork();
			worked.EndScope();
			worked.EndScope();
			Assert.AreEqual(1L, CallReadLatencyCount(workedStore));
		}

		[TestMethod]
		public void MetricsCallAbandonedQueryCountsOnce()
		{
			MetricsCall call = BeginOwnershipCall(
				MetricsOperation.Query,
				out MetricsStore store);
			call.CompleteAbandoned();
			call.CompleteAbandoned();
			call.CompleteSuccess();
			Assert.AreEqual(1L, MetricsTestState.ReadCluster(store).QueryAbandoned);
		}

		[TestMethod]
		public void MetricsCallCompletionAfterDisableIsIgnored()
		{
			client.DisableMetrics();
			client.EnableMetrics(ScriptedMetricsPolicy());
			Cluster cluster = client.Cluster;

			try
			{
				using (ApiMetricsCall done = cluster.BeginApiMetrics(
					MetricsOperation.Read,
					ApiExecutionMode.Blocking))
				{
					cluster.CaptureMetricsCall().CompleteSuccess();
				}

				using ApiMetricsCall inFlight = cluster.BeginApiMetrics(
					MetricsOperation.Read,
					ApiExecutionMode.Blocking);
				MetricsCall context = cluster.CaptureMetricsCall();
				client.DisableMetrics();

				MetricsSnapshot before = client.GetMetricsSnapshot();
				Assert.AreEqual(1L, before.Cluster.Latency.Read.Buckets.Sum());
				context.CompleteSuccess();
				MetricsSnapshot after = client.GetMetricsSnapshot();

				Assert.AreEqual(
					before.Cluster.Latency.Read.Buckets.Sum(),
					after.Cluster.Latency.Read.Buckets.Sum());
				Assert.AreEqual(before.Cluster.CommandCount, after.Cluster.CommandCount);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsCallCompletionAfterCloseDoesNotThrow()
		{
			AerospikeClient closing = new(
				ConfigClientScope.CreateClientPolicy(),
				SuiteHelpers.hosts);

			try
			{
				closing.EnableMetrics(ScriptedMetricsPolicy());
				Cluster cluster = closing.Cluster;
				MetricsSnapshot before;
				MetricsSnapshot after;

				// Control: a completion before the close changes the counts.
				using (ApiMetricsCall done = cluster.BeginApiMetrics(
					MetricsOperation.Read,
					ApiExecutionMode.Blocking))
				{
					cluster.CaptureMetricsCall().CompleteSuccess();
				}

				using (ApiMetricsCall inFlight = cluster.BeginApiMetrics(
					MetricsOperation.Read,
					ApiExecutionMode.Blocking))
				{
					MetricsCall context = cluster.CaptureMetricsCall();
					closing.Close();
					before = closing.GetMetricsSnapshot();
					context.CompleteSuccess();
					context.CompleteFailure();
					after = closing.GetMetricsSnapshot();
				}

				Assert.AreEqual(1L, before.Cluster.Latency.Read.Buckets.Sum());
				Assert.AreEqual(
					before.Cluster.Latency.Read.Buckets.Sum(),
					after.Cluster.Latency.Read.Buckets.Sum());
				Assert.AreEqual(before.Cluster.CommandCount, after.Cluster.CommandCount);
			}
			finally
			{
				closing.Close();
			}
		}

		[TestMethod]
		public void MetricsIteratorCloseAndDisposeCompleteOnce()
		{
			TestQueryExecutor closed = new();
			RecordSet closedSet = new(closed, 4, CancellationToken.None);
			closedSet.Close();
			closedSet.Close();
			closedSet.Dispose();
			Assert.AreEqual(1, closed.AbandonedCount);
			Assert.AreEqual(0, closed.SuccessCount);
			Assert.AreEqual(0, closed.FailureCount);

			TestQueryExecutor finished = new();
			RecordSet finishedSet = new(finished, 4, CancellationToken.None);
			finishedSet.Put(RecordSet.END);
			Assert.IsFalse(finishedSet.Next());
			finishedSet.Close();
			finishedSet.Dispose();
			Assert.AreEqual(1, finished.SuccessCount);
			Assert.AreEqual(0, finished.AbandonedCount);
			Assert.AreEqual(0, finished.FailureCount);
		}

		[TestMethod]
		public void MetricsCommandOriginInternalNeverCounts()
		{
			client.DisableMetrics();
			MetricsPolicy metricsPolicy = ScriptedMetricsPolicy();
			metricsPolicy.UsageEnabled = true;
			client.EnableMetrics(metricsPolicy);
			Cluster cluster = client.Cluster;
			Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-command-origin");
			WritePolicy policy = new();

			try
			{
				MetricsSnapshot start = client.GetMetricsSnapshot();
				_ = new TestOriginWriteCommand(cluster, policy, key, userCall: false);
				MetricsSnapshot internalOnly = client.GetMetricsSnapshot();
				Assert.AreEqual(start.Usage.ApiBlocking, internalOnly.Usage.ApiBlocking);
				Assert.AreEqual(start.Cluster.CommandCount, internalOnly.Cluster.CommandCount);

				// Control: a user call is counted, so the check above can fail.
				_ = new TestOriginWriteCommand(cluster, policy, key, userCall: true);
				MetricsSnapshot user = client.GetMetricsSnapshot();
				Assert.AreEqual(start.Usage.ApiBlocking + 1, user.Usage.ApiBlocking);
				Assert.AreEqual(start.Cluster.CommandCount + 1, user.Cluster.CommandCount);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		private sealed class TestOriginWriteCommand : SyncWriteCommand
		{
			internal TestOriginWriteCommand(
				Cluster cluster,
				WritePolicy policy,
				Key key,
				bool userCall)
				: base(
					cluster,
					policy,
					key,
					userCall ? CommandOrigin.UserCall : CommandOrigin.Internal)
			{
			}

			protected internal override void WriteBuffer()
			{
			}

			protected internal override void ParseResult(Node node, Connection conn)
			{
			}
		}

		private static void AssertThrows<T>(Action action) where T : Exception
		{
			try
			{
				action();
			}
			catch (T)
			{
				return;
			}
			catch (Exception e)
			{
				Assert.Fail($"Expected {typeof(T).Name}, received {e.GetType().Name}: {e.Message}");
			}

			Assert.Fail($"Expected {typeof(T).Name}");
		}

		private sealed class CapturingMetricsListener : IMetricsListener
		{
			public int EnableCount { get; private set; }
			public int SnapshotCount { get; private set; }
			public int DisableCount { get; private set; }

			public void OnEnable(Cluster cluster, MetricsPolicy policy) => EnableCount++;

			public void OnSnapshot(Cluster cluster) => SnapshotCount++;

			public void OnNodeClose(Node node) { }

			public void OnDisable(Cluster cluster) => DisableCount++;
		}

		private sealed class CapturingMetricsExporter : IMetricsExporter
		{
			internal MetricsSnapshot Snapshot { get; private set; }

			public void Export(MetricsSnapshot snapshot)
			{
				Snapshot = snapshot;
			}
		}

		/// <summary>
		/// A connection to a loopback listener, with its own pool, for the recover tests.
		/// </summary>
		private sealed class RecoverFixture : IDisposable
		{
			private readonly TcpListener listener;
			private readonly Socket peer;
			private readonly Connection connection;

			internal RecoverFixture()
			{
				listener = new TcpListener(IPAddress.Loopback, 0);
				listener.Start();
				Task<Socket> accepted = listener.AcceptSocketAsync();
				connection = new Connection(
					new IPEndPoint(
						IPAddress.Loopback,
						((IPEndPoint)listener.LocalEndpoint).Port),
					5000,
					null,
					new Pool<Connection>(0, 1));
				peer = accepted.GetAwaiter().GetResult();
			}

			internal ConnectionRecover Start(Node node)
			{
				Connection.ReadTimeout timeout =
					new(new byte[8], 0, 8, Command.STATE_READ_HEADER);
				return new ConnectionRecover(connection, node, 1000, timeout, true);
			}

			/// <summary>One proto header that announces an empty body.</summary>
			internal void SendEmptyResponse()
			{
				peer.Send(new byte[8]);
			}

			public void Dispose()
			{
				connection.Close();
				peer.Dispose();
				listener.Stop();
			}
		}

		/// <summary>
		/// The first export blocks until released. Every export records the thread kind and
		/// whether the snapshot holds a departed line of the tracked node.
		/// </summary>
		private sealed class GatedExporter : IMetricsExporter
		{
			private readonly string trackedName;
			private readonly object sync = new();
			private readonly List<(bool OnReporter, bool HasDeparted)> exports = new();
			private int calls;
			internal readonly ManualResetEventSlim Entered = new(false);
			internal readonly ManualResetEventSlim Release = new(false);

			internal GatedExporter(string trackedName = null)
			{
				this.trackedName = trackedName;
			}

			internal int Count => Volatile.Read(ref calls);

			internal (bool OnReporter, bool HasDeparted)[] Exports
			{
				get
				{
					lock (sync)
					{
						return exports.ToArray();
					}
				}
			}

			public void Export(MetricsSnapshot snapshot)
			{
				lock (sync)
				{
					exports.Add((
						Thread.CurrentThread.Name == "metrics-reporter",
						trackedName != null &&
							snapshot.NodesDeparted.Any(item => item.Name == trackedName)));
				}

				if (Interlocked.Increment(ref calls) == 1)
				{
					Entered.Set();
					Release.Wait();
				}
			}
		}

		private sealed class CallInDisableMetricsListener : IMetricsListener
		{
			private readonly IAerospikeClient target;
			private readonly Key key;

			internal int Calls { get; private set; }

			internal CallInDisableMetricsListener(IAerospikeClient target, Key key)
			{
				this.target = target;
				this.key = key;
			}

			public void OnEnable(Cluster cluster, MetricsPolicy policy) { }

			public void OnSnapshot(Cluster cluster) { }

			public void OnNodeClose(Node node) { }

			public void OnDisable(Cluster cluster)
			{
				target.Get(null, key);
				Calls++;
			}
		}

		private sealed class FailingMetricsListener : IMetricsListener
		{
			public int DisableCount { get; private set; }

			public void OnEnable(Cluster cluster, MetricsPolicy policy) =>
				throw new InvalidOperationException("Expected metrics listener failure");

			public void OnSnapshot(Cluster cluster) { }

			public void OnNodeClose(Node node) { }

			public void OnDisable(Cluster cluster) => DisableCount++;
		}

		private sealed class FailingDisableOnceMetricsListener : IMetricsListener
		{
			private int disableCount;

			public void OnEnable(Cluster cluster, MetricsPolicy policy) { }

			public void OnSnapshot(Cluster cluster) { }

			public void OnNodeClose(Node node) { }

			public void OnDisable(Cluster cluster)
			{
				if (Interlocked.Increment(ref disableCount) == 1)
				{
					throw new InvalidOperationException("Expected metrics listener disable failure");
				}
			}
		}

		private sealed class TestAsyncOpeningCommand : AsyncCommand
		{
			private static readonly FieldInfo ConnectionMetricsField =
				typeof(AsyncCommand).GetField(
					"connectionMetrics",
					BindingFlags.Instance | BindingFlags.NonPublic);
			private static readonly FieldInfo OpeningConnectionField =
				typeof(AsyncCommand).GetField(
					"openingConnection",
					BindingFlags.Instance | BindingFlags.NonPublic);
			private static readonly FieldInfo TotalWatchField =
				typeof(AsyncCommand).GetField(
					"totalWatch",
					BindingFlags.Instance | BindingFlags.NonPublic);
			private static readonly MethodInfo ConnectionReadyMethod =
				typeof(AsyncCommand).GetMethod(
					"ConnectionReady",
					BindingFlags.Instance | BindingFlags.NonPublic);

			internal int WriteCount { get; private set; }

			internal TestAsyncOpeningCommand(
				AsyncCluster cluster,
				MetricsStore session,
				AsyncNode node)
				: base(
					cluster,
					new Policy { totalTimeout = 0 },
					SuiteHelpers.ns)
			{
				this.node = node;
				ConnectionMetricsField.SetValue(
					this,
					BeginValidationOpen(session));
				OpeningConnectionField.SetValue(this, 1);
			}

			internal void ExpireTotalTimeout()
			{
				TotalWatchField.SetValue(this, ValueStopwatch.StartNew());
			}

			internal void Ready()
			{
				ConnectionReadyMethod.Invoke(this, null);
			}

			protected internal override Node GetNode(Cluster cluster) => node;

			protected override Latency.LatencyType GetLatencyType() =>
				Latency.LatencyType.READ;

			protected internal override void WriteBuffer()
			{
				WriteCount++;
			}

			protected internal override AsyncCommand CloneCommand() => null;

			protected internal override void ParseCommand() { }

			protected internal override bool PrepareRetry(bool timeout) => false;

			protected internal override void OnSuccess() { }

			protected internal override void OnFailure(AerospikeException ae) { }
		}

		private sealed class TestQueryExecutor : IQueryExecutor, IQueryMetrics
		{
			internal Exception Failure { get; init; }
			internal int SuccessCount { get; private set; }
			internal int FailureCount { get; private set; }
			internal int AbandonedCount { get; private set; }

			public bool StopThreads(Exception cause) => true;

			public void CheckForException()
			{
				if (Failure != null)
				{
					throw Failure;
				}
			}

			void IQueryMetrics.RecordQueued(int delta)
			{
			}

			void IQueryMetrics.RecordAbandoned()
			{
				AbandonedCount++;
			}

			void IQueryMetrics.CompleteSuccess()
			{
				SuccessCount++;
			}

			void IQueryMetrics.CompleteFailure()
			{
				FailureCount++;
			}
		}

		private sealed class TestMetricsClock : IMetricsClock
		{
			internal int TimestampCallCount { get; private set; }
			internal long ElapsedNanoseconds { get; init; } = 1_000_000;

			public long GetTimestamp()
			{
				TimestampCallCount++;
				return TimestampCallCount;
			}

			public long GetElapsedNanoseconds(long startTimestamp)
			{
				return ElapsedNanoseconds;
			}
		}

		private sealed class ManualMetricsClock : IMetricsClock
		{
			private long now = 1_000_000_000;

			internal void Advance(TimeSpan elapsed)
			{
				now += elapsed.Ticks * 100;
			}

			public long GetTimestamp()
			{
				return now;
			}

			public long GetElapsedNanoseconds(long startTimestamp)
			{
				return now - startTimestamp;
			}
		}

		private sealed class TestMetricsRandom : IMetricsRandom
		{
			private readonly Queue<ulong> values;

			internal int CallCount { get; private set; }

			internal TestMetricsRandom(params ulong[] values)
			{
				this.values = new Queue<ulong>(values);
			}

			public ulong NextUInt64()
			{
				CallCount++;
				return values.Count == 0 ? 0 : values.Dequeue();
			}
		}
	}
}
