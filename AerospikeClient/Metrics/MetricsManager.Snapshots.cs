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

using System.Collections.ObjectModel;

namespace Aerospike.Client
{
	internal sealed partial class MetricsManager
	{
		internal void ResetProcessSamplers()
		{
			PullProcessSampler.Reset();
			ReporterProcessSampler.Reset();
		}

		internal void ClearFrozenSnapshot()
		{
			frozenFile = null;
		}

		internal void FreezeSnapshot(MetricsSnapshot snapshot)
		{
			frozenFile = snapshot == null
				? null
				: new MetricsFrozenFile(snapshot.File, snapshot.FileNodes);
		}

		internal MetricsSnapshot BuildSnapshot(
			Cluster cluster,
			bool? metricsEnabledOverride = null,
			bool reporterSnapshot = false)
		{
			lock (cluster.metricsLock)
			{
				MetricsStoreSnapshot view = ReadStoreSnapshot(
					cluster,
					reporterSnapshot
						? ReporterProcessSampler
						: PullProcessSampler);

				if (view == null)
				{
					return BuildUncollectedSnapshot(cluster);
				}

				MetricsRuntimeView runtime = view.Runtime;
				Dictionary<string, MetricsRuntimeNodeView> runtimeNodes =
					runtime.Nodes.ToDictionary(
						node => node.Name,
						StringComparer.Ordinal);
				List<NodeMetricsSnapshot> nodes = new(runtimeNodes.Count);
				Dictionary<string, NodeMetricsSnapshot> nodesByName =
					new(runtimeNodes.Count, StringComparer.Ordinal);

				foreach (KeyValuePair<string, MetricsRuntimeNodeView> entry in
					runtimeNodes.OrderBy(
						entry => entry.Key,
						StringComparer.Ordinal))
				{
					if (!view.Nodes.TryGetValue(
						entry.Key,
						out MetricsNodeView nodeView))
					{
						nodeView = EmptyNodeView(entry.Key);
					}
					NodeMetricsSnapshot nodeSnapshot = BuildNodeSnapshot(
						nodeView,
						entry.Value,
						view.OperationalEnabled);
					nodes.Add(nodeSnapshot);
					nodesByName[entry.Key] = nodeSnapshot;
				}
				IReadOnlyList<NodeMetricsSnapshot> fileNodes =
					BuildFileNodes(view, runtime, nodesByName);

				MetricsDepartureCapture departureCapture =
					view.Departures ?? MetricsDepartureCapture.Empty;
				List<MetricsDepartedNodeCapture> visibleDepartures =
					departureCapture.Nodes
						.Where(departed =>
							!runtimeNodes.ContainsKey(departed.Name))
						.ToList();
				List<NodeMetricsSnapshot> departedNodes =
					new(visibleDepartures.Count);

				foreach (MetricsDepartedNodeCapture departed in
					visibleDepartures)
				{
					departedNodes.Add(BuildNodeSnapshot(
						departed.View,
						new MetricsRuntimeNodeView(
							departed.Name,
							departed.Address,
							departed.Port,
							0,
							0,
							departed.ErrorRate,
							(departed.File ?? MetricsNodeFile.Empty).SyncConnections,
							(departed.File ?? MetricsNodeFile.Empty).AsyncConnections,
							false,
							departed.File ?? MetricsNodeFile.Empty),
						view.OperationalEnabled));
				}
				MetricsFileFields file = BuildFileFields(cluster, runtime);

				ClusterMetricsSnapshot clusterSnapshot = new(
					runtime.ConnectionsInUse,
					runtime.ConnectionsInPool,
					runtime.ActiveNodes,
					runtime.RecoverQueueSize,
					view.ConnectionsOpened,
					view.ConnectionsClosed,
					view.InvalidNodes,
					view.OperationalEnabled ? view.CommandCount : 0,
					view.OperationalEnabled ? view.CommandRetries : 0,
					view.OperationalEnabled ? view.ClientTimeouts : 0,
					view.OperationalEnabled ? view.ServerTimeouts : 0,
					view.OperationalEnabled ? view.BatchPartialFailures : 0,
					view.OperationalEnabled
						? new ClusterLatencyMetricsSnapshot(
							GetLatency(
								view.CallLatency,
								Latency.LatencyType.READ),
							GetLatency(
								view.CallLatency,
								Latency.LatencyType.WRITE),
							GetLatency(
								view.CallLatency,
								Latency.LatencyType.BATCH),
							GetLatency(
								view.CallLatency,
								Latency.LatencyType.QUERY))
						: null,
					view.OperationalEnabled
						? new ValidationMetricsSnapshot(
							view.ConnectionOpenFailures,
							view.ConnectionTlsFailures,
							view.ConnectionAuthFailures)
						: null,
					view.OperationalEnabled ? view.RecoverEnqueued : 0,
					view.OperationalEnabled ? view.RecoverCompleted : 0,
					view.OperationalEnabled ? view.RecoverAborted : 0,
					view.OperationalEnabled ? view.TimeoutImmediate : 0,
					view.OperationalEnabled ? view.QueryRecordsQueued : 0,
					view.OperationalEnabled
						? view.QueryServersConcurrent
						: 0,
					view.OperationalEnabled ? view.QueryAbandoned : 0,
					view.OperationalEnabled ? runtime.CpuPercent : 0,
					view.OperationalEnabled ? runtime.MemoryBytes : 0,
					view.OperationalEnabled ? view.TendDuration : null);
				UsageMetricsSnapshot usageSnapshot = view.UsageEnabled
					? new UsageMetricsSnapshot(
						view.ApiBlocking,
						view.ApiDeferred,
						view.ApiBackground)
					: UsageMetricsSnapshot.Empty;

				MetricsFrozenFile frozen = frozenFile;

				if (!cluster.MetricsEnabled && frozen != null)
				{
					file = frozen.Fields;
					fileNodes = frozen.Nodes;
				}

				return new MetricsSnapshot(
					new DateTimeOffset(
						DateTime.SpecifyKind(
							runtime.Timestamp,
							DateTimeKind.Utc)),
					metricsEnabledOverride ?? cluster.MetricsEnabled,
					view.OperationalEnabled,
					view.UsageEnabled,
					runtime.ClientType,
					runtime.ClientVersion,
					runtime.ClusterName,
					runtime.AppId,
					runtime.Labels,
					view.LatencyUnit,
					view.LatencyColumns,
					view.LatencyShift,
					clusterSnapshot,
					usageSnapshot,
					nodes,
					departedNodes,
					departureCapture.PossiblyTruncated,
					file,
					fileNodes,
					departureCapture.Token);
			}
		}

		private MetricsSnapshot BuildUncollectedSnapshot(Cluster cluster)
		{
			Node[] nodeArray = cluster.Nodes;
			ReadRuntimeNodes(
				nodeArray,
				out List<MetricsRuntimeNodeView> runtimeNodes,
				out int activeNodes,
				out int connectionsInPool,
				out int connectionsInUse);
			List<NodeMetricsSnapshot> nodeSnapshots = new(activeNodes);
			List<NodeMetricsSnapshot> fileNodes = new(runtimeNodes.Count);

			foreach (MetricsRuntimeNodeView node in runtimeNodes)
			{
				NodeMetricsSnapshot nodeSnapshot = BuildNodeSnapshot(
					EmptyNodeView(node.Name),
					node,
					false);
				fileNodes.Add(nodeSnapshot);

				if (node.Active)
				{
					nodeSnapshots.Add(nodeSnapshot);
				}
			}
			nodeSnapshots.Sort((left, right) =>
				string.CompareOrdinal(left.Name, right.Name));

			Dictionary<string, string> labels =
				cluster.MetricsPolicy?.labels == null
					? new Dictionary<string, string>(StringComparer.Ordinal)
					: new Dictionary<string, string>(
						cluster.MetricsPolicy.labels,
						StringComparer.Ordinal);
			string metricsAppId = cluster.appId;

			if (string.IsNullOrEmpty(metricsAppId) &&
				cluster.user?.Length > 0)
			{
				metricsAppId = ByteUtil.Utf8ToString(
					cluster.user,
					0,
					cluster.user.Length);
			}
			if (string.IsNullOrEmpty(metricsAppId))
			{
				metricsAppId = "not-set";
			}

			PullProcessSampler.Read(
				out double cpuPercent,
				out _,
				out long fileMemoryBytes);
			MetricsFileFields file = BuildFileFields(
				cluster,
				GetFileAppId(null, cluster),
				cpuPercent,
				fileMemoryBytes);
			MetricsFrozenFile frozen = frozenFile;

			if (!cluster.MetricsEnabled && frozen != null)
			{
				file = frozen.Fields;
				fileNodes = new List<NodeMetricsSnapshot>(frozen.Nodes);
			}

			MetricsPolicy policy =
				cluster.MetricsPolicy ?? new MetricsPolicy();
			return new MetricsSnapshot(
				DateTimeOffset.UtcNow,
				false,
				false,
				false,
				"csharp",
				cluster.client.clientVersion,
				cluster.clusterName ?? string.Empty,
				metricsAppId,
				labels,
				policy.LatencyUnit,
				policy.LatencyColumns,
				policy.LatencyShift,
				new ClusterMetricsSnapshot(
					connectionsInUse,
					connectionsInPool,
					nodeSnapshots.Count,
					cluster.GetRecoverQueueSize()),
				UsageMetricsSnapshot.Empty,
				nodeSnapshots,
				Array.Empty<NodeMetricsSnapshot>(),
				false,
				file,
				fileNodes);
		}

		private static void ReadRuntimeNodes(
			Node[] nodeArray,
			out List<MetricsRuntimeNodeView> runtimeNodes,
			out int activeNodes,
			out int connectionsInPool,
			out int connectionsInUse)
		{
			runtimeNodes = new List<MetricsRuntimeNodeView>(nodeArray.Length);
			activeNodes = 0;
			connectionsInPool = 0;
			connectionsInUse = 0;

			foreach (Node node in nodeArray)
			{
				if (node.MetricsDepartureTransferred)
				{
					// A departed node is listed as a departed line only.
					continue;
				}

				ConnectionStats sync = node.GetConnectionStats();
				ConnectionStats async = node is AsyncNode asyncNode
					? asyncNode.GetAsyncConnectionStats()
					: new ConnectionStats(0, 0, 0, 0);
				int inPool = sync.inPool + async.inPool;
				int inUse = sync.inUse + async.inUse;
				bool active = node.Active;

				if (active)
				{
					activeNodes++;
					connectionsInPool += inPool;
					connectionsInUse += inUse;
				}
				runtimeNodes.Add(new MetricsRuntimeNodeView(
					node.Name,
					node.address.Address.ToString(),
					node.address.Port,
					inPool,
					inUse,
					node.GetErrorRate(),
					sync,
					async,
					active,
					new MetricsNodeFile(sync, async, node.GetFileNamespaces())));
			}
		}

		private static string GetFileAppId(
			MetricsPublication publication,
			Cluster cluster)
		{
			string appId = publication?.FileAppId ?? cluster.appId;

			if (appId == null &&
				publication == null &&
				cluster.user?.Length > 0)
			{
				appId = ByteUtil.Utf8ToString(
					cluster.user,
					0,
					cluster.user.Length);
			}
			return appId ?? string.Empty;
		}

		private static MetricsFileFields BuildFileFields(
			Cluster cluster,
			string appId,
			double cpuPercent,
			long fileMemoryBytes)
		{
			ThreadPool.GetMaxThreads(
				out int workerThreadsMax,
				out int completionPortThreadsMax);
			ThreadPool.GetAvailableThreads(
				out int workerThreads,
				out int completionPortThreads);
			return new MetricsFileFields(
				appId,
				cpuPercent,
				fileMemoryBytes,
				cluster.InvalidNodeCount,
				cluster.GetCommandCount(),
				cluster.GetRetryCount(),
				cluster.GetDelayQueueTimeoutCount(),
				workerThreadsMax - workerThreads,
				completionPortThreadsMax - completionPortThreads);
		}

		private static MetricsFileFields BuildFileFields(
			Cluster cluster,
			MetricsRuntimeView runtime)
		{
			return BuildFileFields(
				cluster,
				runtime.FileAppId,
				runtime.CpuPercent,
				runtime.FileMemoryBytes);
		}

		private static List<NodeMetricsSnapshot> BuildFileNodes(
			MetricsStoreSnapshot view,
			MetricsRuntimeView runtime,
			Dictionary<string, NodeMetricsSnapshot> nodesByName)
		{
			List<NodeMetricsSnapshot> fileNodes =
				new(runtime.FileNodes.Count);

			foreach (MetricsRuntimeNodeView node in runtime.FileNodes)
			{
				if (nodesByName.TryGetValue(
					node.Name,
					out NodeMetricsSnapshot snapshot))
				{
					fileNodes.Add(snapshot);
					continue;
				}

				MetricsNodeView nodeView = null;
				view.FileNodeViews?.TryGetValue(node.Name, out nodeView);
				fileNodes.Add(BuildNodeSnapshot(
					nodeView ?? EmptyNodeView(node.Name),
					node,
					view.OperationalEnabled));
			}
			return fileNodes;
		}

		internal MetricsStoreSnapshot ReadStoreSnapshot(
			Cluster cluster,
			MetricsProcessSampler processSampler)
		{
			while (true)
			{
				MetricsPublication current = publication;

				if (current == null)
				{
					return null;
				}

				Node[] nodeArray = cluster.Nodes;
				ReadRuntimeNodes(
					nodeArray,
					out List<MetricsRuntimeNodeView> allNodes,
					out int activeNodes,
					out int connectionsInPool,
					out int connectionsInUse);
				List<MetricsRuntimeNodeView> nodeViews =
					allNodes.Where(node => node.Active).ToList();
				double cpuPercent = 0;
				long memoryBytes = 0;
				long fileMemoryBytes = 0;

				if (current.Store.AcceptsWrites ||
					ReferenceEquals(
						processSampler,
						ReporterProcessSampler))
				{
					(processSampler ?? PullProcessSampler).Read(
						out cpuPercent,
						out memoryBytes,
						out fileMemoryBytes);
				}
				else if (current.Config.OperationalEnabled)
				{
					cpuPercent = FrozenCpuPercent;
					memoryBytes = FrozenMemoryBytes;
				}
				ThreadPool.GetMaxThreads(
					out int workerThreadsMax,
					out int completionPortThreadsMax);
				ThreadPool.GetAvailableThreads(
					out int workerThreads,
					out int completionPortThreads);

				MetricsStoreSnapshot view =
					current.Store.Read(current.Config);

				if (view == null ||
					!ReferenceEquals(publication, current) ||
					!ReferenceEquals(cluster.Nodes, nodeArray))
				{
					continue;
				}

				return view with
				{
					Runtime = new MetricsRuntimeView(
						DateTime.UtcNow,
						"csharp",
						cluster.client.clientVersion,
						cluster.clusterName ?? string.Empty,
						current.AppId,
						GetFileAppId(current, cluster),
						current.Labels,
						cpuPercent,
						memoryBytes,
						fileMemoryBytes,
						activeNodes,
						cluster.InvalidNodeCount,
						cluster.GetRecoverQueueSize(),
						connectionsInPool,
						connectionsInUse,
						workerThreadsMax - workerThreads,
						completionPortThreadsMax - completionPortThreads,
						Array.AsReadOnly(nodeViews.ToArray()),
						Array.AsReadOnly(allNodes.ToArray())),
					Config = current.Config
				};
			}
		}

		private static MetricsNodeView EmptyNodeView(string name)
		{
			return new MetricsNodeView(
				name,
				0,
				0,
				0,
				0,
				0,
				0,
				Array.Empty<long>(),
				new ReadOnlyDictionary<string, MetricsNamespaceView>(
					new Dictionary<string, MetricsNamespaceView>(
						StringComparer.Ordinal)));
		}

		private static NodeMetricsSnapshot BuildNodeSnapshot(
			MetricsNodeView node,
			MetricsRuntimeNodeView runtime,
			bool operationalEnabled)
		{
			List<NamespaceMetricsSnapshot> namespaces =
				new(node.Namespaces.Count);
			MetricsNodeFile runtimeFile = runtime?.File ?? MetricsNodeFile.Empty;

			if (operationalEnabled)
			{
				foreach (KeyValuePair<string, MetricsNamespaceView> entry in
					node.Namespaces.OrderBy(
						entry => entry.Key,
						StringComparer.Ordinal))
				{
					MetricsNamespaceView ns = entry.Value;
					runtimeFile.Namespaces.TryGetValue(
						ns.Namespace,
						out MetricsNamespaceFile nsFile);
					namespaces.Add(new NamespaceMetricsSnapshot(
						ns.Namespace,
						ns.Errors,
						ns.ClientTimeouts,
						ns.ServerTimeouts,
						ns.KeyBusy,
						ns.RecordTooBig,
						ns.DeviceOverload,
						ns.BytesIn,
						ns.BytesOut,
						new NamespaceLatencyMetricsSnapshot(
							GetLatency(
								ns,
								Latency.LatencyType.READ),
							GetLatency(
								ns,
								Latency.LatencyType.WRITE),
							GetLatency(
								ns,
								Latency.LatencyType.BATCH),
							GetLatency(
								ns,
								Latency.LatencyType.QUERY)),
						nsFile.Errors,
						nsFile.Timeouts,
						nsFile.KeyBusy));
				}
			}

			MetricsNodeFile file = runtimeFile;
			return new NodeMetricsSnapshot(
				node.Name,
				runtime?.Address ?? string.Empty,
				runtime?.Port ?? 0,
				runtime?.ErrorRate ?? 0,
				new ConnectionMetricsSnapshot(
					runtime?.ConnectionsInUse ?? 0,
					runtime?.ConnectionsInPool ?? 0,
					node.Opened,
					node.Closed,
					operationalEnabled ? node.PoolExhausted : 0,
					operationalEnabled ? node.OpenFailures : 0,
					operationalEnabled ? node.TlsHandshakeFailures : 0,
					operationalEnabled ? node.AuthFailures : 0),
				operationalEnabled
					? new NodeLatencyMetricsSnapshot(
						node.ConnectionLatency)
					: null,
				namespaces,
				file.SyncConnections,
				file.AsyncConnections,
				file.Namespaces);
		}

		private static IReadOnlyList<long> GetLatency(
			MetricsNamespaceView ns,
			Latency.LatencyType type)
		{
			return ns.Latency.TryGetValue(
				type,
				out IReadOnlyList<long> buckets)
					? buckets
					: Array.Empty<long>();
		}

		private static IReadOnlyList<long> GetLatency(
			IReadOnlyDictionary<
				Latency.LatencyType,
				IReadOnlyList<long>> latency,
			Latency.LatencyType type)
		{
			return latency != null &&
				latency.TryGetValue(type, out IReadOnlyList<long> buckets)
					? buckets
					: Array.Empty<long>();
		}
	}
}
