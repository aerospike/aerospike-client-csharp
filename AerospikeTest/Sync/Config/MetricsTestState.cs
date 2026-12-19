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
using System.Collections.Concurrent;
using System.Reflection;

namespace Aerospike.Test
{
	/// <summary>
	/// Reflection-based inspection of store-owned histogram state, used to prove
	/// that policy application reshapes eagerly and snapshot reads only copy.
	/// </summary>
	internal static class MetricsTestState
	{
		private const BindingFlags Private =
			BindingFlags.Instance | BindingFlags.NonPublic;

		internal static LatencyBuckets[] CallLatency(MetricsStore store) =>
			Get<LatencyBuckets[]>(store, "callLatency");

		internal static LatencyBuckets Tend(MetricsStore store) =>
			Get<LatencyBuckets>(store, "tendDuration");

		internal static IReadOnlyList<NodeMetrics> NodeEntries(
			MetricsStore store) =>
			Get<ConcurrentDictionary<string, NodeMetrics>>(store, "nodes")
				.OrderBy(item => item.Key, StringComparer.Ordinal)
				.Select(item => item.Value)
				.ToArray();

		/// <summary>
		/// The stored cluster counters of a store with no cluster gauges. The read ignores the
		/// operational and usage switches, so it shows a value that the public snapshot hides.
		/// </summary>
		internal static ClusterMetricsSnapshot ReadCluster(MetricsStore store) =>
			store.ReadCluster(RawSettings(store), 0, 0, 0, 0, 0, 0);

		private static MetricsSettings RawSettings(MetricsStore store)
		{
			MetricsHistogramShape shape = store.Settings.Shape;

			return new MetricsSettings(
				new MetricsPolicy
				{
					OperationalEnabled = true,
					UsageEnabled = true,
					LatencyUnit = shape.Unit,
					LatencyColumns = shape.Columns,
					LatencyShift = shape.Shift
				},
				store.Settings.PolicyGeneration,
				shape);
		}

		/// <summary>
		/// The snapshot of every store entry that recorded something, with operational
		/// metrics on, by node name. The identity values are empty.
		/// </summary>
		internal static IReadOnlyDictionary<string, NodeMetricsSnapshot> ReadNodes(
			MetricsStore store)
		{
			MetricsHistogramShape shape = store.Settings.Shape;

			return Get<ConcurrentDictionary<string, NodeMetrics>>(store, "nodes")
				.Where(item => !item.Value.IsEmpty(shape))
				.ToDictionary(
					item => item.Key,
					item => item.Value.Snapshot(Runtime(item.Key), shape, true),
					StringComparer.Ordinal);
		}

		/// <summary>
		/// The node values that the metrics object does not hold.
		/// </summary>
		internal static NodeMetricsSnapshot Runtime(string name) =>
			new(name, string.Empty, 0, 0, null, null, null);

		internal static NodeMetricsSnapshot ReadDeparted(
			MetricsStore store,
			DepartedEntry entry) =>
			entry.Final.Snapshot(entry.Runtime, store.Settings.Shape, true);

		/// <summary>
		/// Stop the tend thread, so that no info call adds bytes during a test.
		/// </summary>
		internal static void StopTend(Cluster cluster)
		{
			Thread tendThread = (Thread)typeof(Cluster).GetField(
				"tendThread",
				BindingFlags.Instance | BindingFlags.NonPublic).GetValue(cluster);
			cluster.tendValid = false;
			cluster.InterruptTendSleep();
			Assert.IsTrue(tendThread.Join(TimeSpan.FromSeconds(30)));
		}

		/// <summary>
		/// Record one successful batch attempt with the given names and bytes on the node. Each
		/// row adds its request and response row bytes to its namespace, as the batch commands do.
		/// </summary>
		internal static void RecordBatchSuccess(
			MetricsStore store,
			Node node,
			string ns,
			IReadOnlyList<string> namespaces,
			long bytesIn,
			long bytesOut,
			IReadOnlyList<(string Ns, long Out, long In)> rows = null)
		{
			MetricsAttempt attempt = store.BeginCommandCall(Latency.LatencyType.BATCH)
				.BeginAttempt(ns, namespaces, Latency.LatencyType.BATCH);

			if (rows != null)
			{
				foreach ((string rowNs, long rowOut, long rowIn) in rows)
				{
					attempt.RowBytes.AddOut(rowNs, rowOut);
					attempt.RowBytes.BeginInRow(rowNs);
					attempt.RowBytes.EndInRow(rowIn);
				}
			}
			attempt.AddBytes(bytesIn, bytesOut);
			Assert.IsTrue(attempt.TrySucceed(node));
		}

		internal static NamespaceMetricsSnapshot FindNamespace(
			NodeMetricsSnapshot node,
			string name) =>
			node.Namespaces.Single(ns => ns.Name == name);

		/// <summary>
		/// Every store-owned histogram reference, in a stable order.
		/// </summary>
		internal static IReadOnlyList<object> Identities(MetricsStore store)
		{
			List<object> result = new()
			{
				store.Settings,
				CallLatency(store),
				Tend(store)
			};

			foreach (NodeMetrics entry in NodeEntries(store))
			{
				result.Add(entry);
				result.Add(entry.Histograms);
			}
			return result;
		}

		internal static void AssertSameIdentities(
			IReadOnlyList<object> expected,
			IReadOnlyList<object> actual)
		{
			Assert.AreEqual(expected.Count, actual.Count);

			for (int i = 0; i < expected.Count; i++)
			{
				Assert.AreSame(expected[i], actual[i], $"Histogram state {i} changed.");
			}
		}

		/// <summary>
		/// Assert every store-owned histogram is published at exactly
		/// <paramref name="shape"/>.
		/// </summary>
		internal static void AssertShape(
			MetricsStore store,
			MetricsHistogramShape shape)
		{
			Assert.AreEqual(shape, store.Settings.Shape);
			Assert.IsTrue(CallLatency(store).All(buckets => buckets.Matches(shape)));
			Assert.IsTrue(Tend(store).Matches(shape));

			foreach (NodeMetrics entry in NodeEntries(store))
			{
				Assert.IsTrue(entry.Histograms.Matches(shape));
			}
		}

		private static T Get<T>(object target, string name)
		{
			FieldInfo field = target.GetType().GetField(name, Private);
			Assert.IsNotNull(field, $"Missing field {name}.");
			return (T)field.GetValue(target);
		}
	}
}
