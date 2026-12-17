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

using Aerospike.Client.Config;
using System.Collections.ObjectModel;

namespace Aerospike.Client
{
	/// <summary>
	/// Owns the metrics store, delivery (reporter, writer, exporters), the listener transitions
	/// and the snapshot builder of one cluster.
	/// <para>
	/// Lock order: <c>LifecycleLock</c>, then the cluster <c>listenerLock</c>. A snapshot build
	/// takes neither lock. The reporter thread never calls enable, disable, reconfigure or close.
	/// </para>
	/// </summary>
	internal sealed class MetricsManager
	{
		/// <summary>
		/// One exporter and its failure state. After <see cref="FailureThreshold"/> consecutive
		/// failures the exporter is skipped for <see cref="SuspendedCycles"/> cycles.
		/// </summary>
		internal sealed class ExporterSlot
		{
			internal const int FailureThreshold = 3;
			internal const int SuspendedCycles = 3;

			internal readonly IMetricsExporter Exporter;
			private int consecutiveFailures;
			private int suspendRemaining;

			internal ExporterSlot(IMetricsExporter exporter)
			{
				Exporter = exporter;
			}

			internal void Reset()
			{
				lock (this)
				{
					consecutiveFailures = 0;
					suspendRemaining = 0;
				}
			}

			/// <summary>
			/// Offer a snapshot to the exporter. A suspended cycle and a failure return false. A
			/// final export is never skipped and does not change the failure state.
			/// </summary>
			internal bool Export(MetricsSnapshot snapshot, bool final)
			{
				lock (this)
				{
					if (!final && suspendRemaining > 0)
					{
						suspendRemaining--;
						return false;
					}
				}

				try
				{
					Exporter.Export(snapshot);

					if (!final)
					{
						Reset();
					}
					return true;
				}
				catch (Exception e)
				{
					Log.Warn("Metrics exporter failed: " + Util.GetErrorMessage(e));

					if (!final)
					{
						lock (this)
						{
							if (++consecutiveFailures >= FailureThreshold)
							{
								consecutiveFailures = 0;
								suspendRemaining = SuspendedCycles;
							}
						}
					}
					return false;
				}
			}
		}

		[ThreadStatic]
		private static MetricsManager exportingManager;

		private readonly Cluster cluster;
		internal readonly object LifecycleLock = new();
		private volatile MetricsStore store;
		private volatile MetricsSnapshot frozenSnapshot;
		private volatile ExporterSlot[] slots = Array.Empty<ExporterSlot>();
		private readonly Dictionary<IMetricsExporter, ExporterSlot> slotsByExporter =
			new(ReferenceEqualityComparer.Instance);
		internal MetricsReporter Reporter;
		internal MetricsWriter FileWriter;
		internal Action<MetricsReporter> ReporterStarter =
			static reporter => reporter.Start();
		internal Func<string, long, int, int, MetricsWriter> WriterFactory =
			static (dir, limit, columns, shift) =>
				new MetricsWriter(dir, limit, columns, shift);
		private double frozenCpuPercent;
		private long frozenMemoryBytes;
		private readonly MetricsProcessSampler pullProcessSampler = new();
		private readonly MetricsProcessSampler reporterProcessSampler = new();

		internal MetricsManager(Cluster cluster)
		{
			this.cluster = cluster;
			store = new MetricsStore(
				new MetricsPolicy
				{
					OperationalEnabled = false,
					UsageEnabled = false
				},
				active: false);
		}

		internal MetricsStore Store
		{
			get => store;
			set => store = value;
		}

		/// <summary>
		/// Start the call of an API scope. An uninstrumented operation has no call, so the result
		/// is null.
		/// </summary>
		internal MetricsCall BeginCall(MetricsOperation operation, ApiExecutionMode mode)
		{
			if (operation == MetricsOperation.Uninstrumented)
			{
				return null;
			}

			MetricsStore current = store;
			return cluster.MetricsEnabled && current != null
				? current.BeginCall(operation, mode)
				: MetricsCall.Unsampled;
		}

		// ---- Lifecycle ----

		internal void Enable(MetricsPolicy policy)
		{
			RejectLifecycleFromExporter();

			lock (LifecycleLock)
			{
				if (cluster.AllowExplicitMetricsEnable())
				{
					Apply(cluster.MergeMetricsPolicyWithConfig(policy));
					cluster.SetMetricsPolicyBase(policy);

					lock (slotsByExporter)
					{
						// An explicit enable drops the exporters that left the policy.
						slotsByExporter.Clear();

						foreach (ExporterSlot slot in slots)
						{
							slot.Reset();
							slotsByExporter[slot.Exporter] = slot;
						}
					}
				}
			}
		}

		internal void Disable()
		{
			RejectLifecycleFromExporter();

			lock (LifecycleLock)
			{
				if (cluster.AllowExplicitMetricsDisable())
				{
					DisableInternal();
				}
			}
		}

		/// <summary>
		/// Enable the metrics that the configuration file turns on at construction.
		/// </summary>
		internal void EnableConfigured(MetricsPolicy policy)
		{
			lock (LifecycleLock)
			{
				Apply(policy);
			}
		}

		/// <summary>
		/// Apply the metrics section of a configuration reload. A reload that keeps the histogram
		/// shape does not call the listener.
		/// </summary>
		internal void ApplyConfiguration(
			MetricsPolicy candidate,
			IConfigurationData candidateConfig,
			string appId)
		{
			MetricsPolicy previous = cluster.MetricsPolicy;
			candidate.restartRequired = previous != null &&
				(candidate.LatencyColumns != previous.LatencyColumns ||
				candidate.LatencyShift != previous.LatencyShift ||
				candidate.LatencyUnit != previous.LatencyUnit);
			bool desiredEnabled = cluster.MetricsEnabled;

			if (candidateConfig != null && candidateConfig.HasMetrics())
			{
				desiredEnabled = candidateConfig.GetMetricsEnabled().Value;
			}

			if (!cluster.MetricsEnabled && desiredEnabled)
			{
				Apply(candidate, appId, true);
			}
			else if (cluster.MetricsEnabled && !desiredEnabled)
			{
				DisableInternal();
				cluster.MetricsPolicy = candidate;
			}
			else if (cluster.MetricsEnabled)
			{
				Apply(candidate, appId, true, candidate.restartRequired);
			}
			else
			{
				cluster.MetricsPolicy = candidate;
			}
		}

		/// <summary>
		/// Enable metrics, or reconfigure them when they are on. The order is: validate, prepare
		/// the writer, stop the old reporter, call the listener (undo and restart the old reporter
		/// on failure), start the new reporter (same rollback), then commit memory. The commit
		/// cannot fail.
		/// </summary>
		private void Apply(
			MetricsPolicy policy,
			string appId = null,
			bool overrideAppId = false,
			bool callListener = true)
		{
			policy.Validate();
			bool enabling = !cluster.MetricsEnabled;
			MetricsPolicy previousPolicy = cluster.MetricsPolicy;
			IMetricsListener previousListener = enabling ? null : cluster.metricsListener;
			IMetricsListener listener = policy.Listener;
			MetricsStore current = store;
			string fileAppId = ResolveFileAppId(appId, overrideAppId);
			bool deliveryChanged = PrepareDelivery(
				policy,
				previousPolicy,
				out MetricsWriter writer,
				out List<IMetricsExporter> targets);
			bool newWriter = writer != null && !ReferenceEquals(writer, FileWriter);

			if (enabling)
			{
				reporterProcessSampler.Reset();
				pullProcessSampler.Reset();
			}

			// Every off-to-on edge starts a new store. A call that began in an earlier session
			// holds that session's frozen store and cannot write here.
			MetricsStore target = enabling
				? new MetricsStore(policy, fileAppId: fileAppId)
				: current;
			MetricsSettings settings = enabling
				? target.Settings
				: current.CreateSettings(policy, fileAppId);

			// The join of the old reporter waits for an export in flight, so it runs before the
			// listener lock. The tend thread takes that lock and must not wait for an exporter.
			MetricsReporter previousReporter = null;

			if (deliveryChanged)
			{
				previousReporter = Reporter;
				previousReporter?.Stop();
				Reporter = null;
			}

			// The listener lock covers the steps up to the commit, so the tend thread never
			// calls a listener that is half switched.
			lock (cluster.listenerLock)
			{
				if (callListener)
				{
					try
					{
						previousListener?.OnDisable(cluster);
						listener?.OnEnable(cluster, policy);
					}
					catch (Exception e)
					{
						RestartReporter(previousReporter, previousPolicy);
						DisposeNewWriter(newWriter, writer);
						throw UndoListener(
							e,
							enabling,
							listener,
							previousListener,
							previousPolicy,
							current);
					}
				}

				MetricsReporter started = null;

				if (deliveryChanged && targets.Count > 0)
				{
					started = new MetricsReporter(policy.ExportInterval, ExportCycle);

					try
					{
						ReporterStarter(started);
					}
					catch (Exception e)
					{
						started.Stop();
						RestartReporter(previousReporter, previousPolicy);
						DisposeNewWriter(newWriter, writer);
						throw callListener
							? UndoListener(
								e,
								enabling,
								listener,
								previousListener,
								previousPolicy,
								current)
							: e;
					}
				}

				// Memory commit: nothing below can fail.
				MetricsWriter previousWriter = FileWriter;

				if (deliveryChanged)
				{
					slots = CreateSlots(targets);
					FileWriter = writer;
					Reporter = started;
				}
				else
				{
					Reporter?.SetInterval(policy.ExportInterval);
				}

				if (enabling)
				{
					foreach (Node node in cluster.Nodes)
					{
						target.AdmitNode(node);
					}
					cluster.metricsListener = listener;
					cluster.MetricsPolicy = policy;
					store = target;
					cluster.MetricsEnabled = true;
					frozenSnapshot = null;
					frozenCpuPercent = 0;
					frozenMemoryBytes = 0;
				}
				else
				{
					current.Reshape(settings);

					if (callListener)
					{
						cluster.metricsListener = listener;
					}
					cluster.MetricsPolicy = policy;
				}
				policy.restartRequired = false;

				if (deliveryChanged &&
					previousWriter != null &&
					!ReferenceEquals(previousWriter, writer))
				{
					Cleanup(previousWriter.Dispose, "previous metrics writer");
				}
			}
		}

		private Exception UndoListener(
			Exception failure,
			bool enabling,
			IMetricsListener listener,
			IMetricsListener previousListener,
			MetricsPolicy previousPolicy,
			MetricsStore current)
		{
			List<Exception> failures = [failure];

			try
			{
				listener?.OnDisable(cluster);
			}
			catch (Exception cleanupException)
			{
				failures.Add(cleanupException);
			}

			try
			{
				previousListener?.OnEnable(cluster, previousPolicy);
			}
			catch (Exception rollbackException)
			{
				failures.Add(rollbackException);
				FailClosed(current);
			}
			return failures.Count == 1
				? failure
				: new AggregateException(
					enabling
						? "Metrics listener activation cleanup or rollback failed."
						: "Metrics listener reconfiguration cleanup or rollback failed.",
					failures);
		}

		private void DisableInternal()
		{
			if (!cluster.MetricsEnabled)
			{
				return;
			}

			MetricsStore current = store;
			cluster.metricsStopping = true;

			lock (cluster.listenerLock)
			{
				try
				{
					cluster.metricsListener?.OnDisable(cluster);
				}
				catch (Exception disableException)
				{
					try
					{
						cluster.metricsListener?.OnEnable(cluster, cluster.MetricsPolicy);
					}
					catch (Exception rollbackException)
					{
						FailClosed(current);
						throw new AggregateException(
							"Metrics listener disable and rollback both failed.",
							disableException,
							rollbackException);
					}
					cluster.metricsStopping = false;
					throw;
				}
			}

			// The join comes before the final snapshot: a periodic cycle that runs later would
			// acknowledge or export a departed line that the final export also sends.
			Reporter?.Stop();
			Reporter = null;
			RetireInactiveNodes();
			current.Freeze();
			MetricsSnapshot finalSnapshot = BuildSnapshot(true, true);
			frozenCpuPercent = finalSnapshot.Cluster.CpuPercent;
			frozenMemoryBytes = finalSnapshot.Cluster.MemoryBytes;
			frozenSnapshot = finalSnapshot;
			ExportSnapshot(finalSnapshot, true);
			StopDelivery();

			foreach (Node node in cluster.Nodes)
			{
				node.DisableMetrics();
			}
			cluster.MetricsEnabled = false;
			cluster.metricsStopping = false;
		}

		/// <summary>
		/// The metrics part of the cluster close: final export, then stop delivery.
		/// </summary>
		internal void Close()
		{
			lock (LifecycleLock)
			{
				try
				{
					RetireInactiveNodes();

					if (cluster.MetricsEnabled)
					{
						DisableInternal();
					}
				}
				catch (Exception e)
				{
					Log.Warn("DisableMetrics failed: " + Util.GetErrorMessage(e));
					FailClosed(store);
				}

				StopDelivery();
				cluster.metricsListener = null;
			}
		}

		private void FailClosed(MetricsStore current)
		{
			cluster.MetricsEnabled = false;
			cluster.metricsStopping = false;
			StopDelivery();

			foreach (Node node in cluster.Nodes)
			{
				node.DisableMetrics();
			}
			current?.Freeze();
		}

		internal void RejectLifecycleFromExporter()
		{
			if (ReferenceEquals(exportingManager, this))
			{
				throw new AerospikeException(
					ResultCode.PARAMETER_ERROR,
					"Metrics lifecycle methods can not be called from this client's exporter callback.");
			}
		}

		// ---- Nodes ----

		/// <summary>
		/// Attach the nodes that joined the cluster. This runs after the node array is
		/// published. It only moves objects between dictionaries and cannot fail.
		/// </summary>
		internal void OnNodesAdded(IEnumerable<Node> added)
		{
			MetricsStore target = store;

			foreach (Node node in added)
			{
				if (cluster.MetricsEnabled && target != null)
				{
					target.AdmitNode(node);
				}
				else
				{
					// Metrics are off: drop the private object of a node that was created
					// while they were on.
					node.TakePrivateMetrics();
				}
			}
		}

		/// <summary>
		/// A node left the cluster. <c>node.Close()</c> already ran, so the close counters
		/// are in the final copy.
		/// </summary>
		internal void OnNodeRemoved(Node node)
		{
			if (!node.TryMarkMetricsRetired())
			{
				return;
			}

			// Final counters are copied here. Writes that arrive after this point (commands
			// still running on the removed node) are not exported. This matches the Java SDK
			// and the C client.
			store.RetireNode(
				node.Name,
				node.address.Address.ToString(),
				node.address.Port,
				node.GetErrorRate(),
				MetricsNodeFile.Capture(node));
		}

		/// <summary>
		/// Retire the nodes that are inactive but still in the node array.
		/// </summary>
		private void RetireInactiveNodes()
		{
			foreach (Node node in cluster.Nodes)
			{
				if (!node.Active)
				{
					node.Close();
					OnNodeRemoved(node);
				}
			}
		}

		// ---- Delivery ----

		/// <summary>
		/// Choose the exporters of a policy and build the file writer when one is needed. It
		/// starts nothing. The result tells whether the delivery objects change.
		/// </summary>
		private bool PrepareDelivery(
			MetricsPolicy policy,
			MetricsPolicy previousPolicy,
			out MetricsWriter writer,
			out List<IMetricsExporter> targets)
		{
			MetricsExporterMode mode = policy.ResolveExporterMode();
			MetricsWriter previousWriter = FileWriter;
			MetricsReporter previousReporter = Reporter;
			targets = new List<IMetricsExporter>();
			writer = null;

			if (mode == MetricsExporterMode.File && !string.IsNullOrEmpty(policy.ReportDir))
			{
				bool reuseWriter =
					previousWriter != null &&
					previousPolicy != null &&
					previousPolicy.ResolveExporterMode() == MetricsExporterMode.File &&
					previousPolicy.ReportDir == policy.ReportDir &&
					previousPolicy.ReportSizeLimit == policy.ReportSizeLimit &&
					previousPolicy.LatencyUnit == policy.LatencyUnit &&
					previousPolicy.LatencyColumns == policy.LatencyColumns &&
					previousPolicy.LatencyShift == policy.LatencyShift;

				writer = reuseWriter
					? previousWriter
					: WriterFactory(
						policy.ReportDir,
						policy.ReportSizeLimit,
						policy.LatencyColumns,
						policy.LatencyShift);
				targets.Add(writer);
			}
			else if (mode == MetricsExporterMode.Custom)
			{
				targets.AddRange(policy.Exporters);
			}

			bool unchanged =
				previousPolicy != null &&
				DeliveryEquals(previousPolicy, policy) &&
				(targets.Count == 0
					? previousReporter == null
					: previousReporter != null &&
						(mode != MetricsExporterMode.File ||
							ReferenceEquals(previousWriter, writer)));
			return !unchanged;
		}

		private ExporterSlot[] CreateSlots(List<IMetricsExporter> targets)
		{
			ExporterSlot[] created = new ExporterSlot[targets.Count];

			lock (slotsByExporter)
			{
				for (int i = 0; i < created.Length; i++)
				{
					if (!slotsByExporter.TryGetValue(targets[i], out ExporterSlot slot))
					{
						slot = new ExporterSlot(targets[i]);
						slotsByExporter.Add(targets[i], slot);
					}
					created[i] = slot;
				}
			}
			return created;
		}

		private void RestartReporter(MetricsReporter previous, MetricsPolicy previousPolicy)
		{
			if (previous == null)
			{
				return;
			}

			MetricsReporter restored = new(previousPolicy.ExportInterval, ExportCycle);

			try
			{
				restored.Start();
				Reporter = restored;
			}
			catch (Exception e)
			{
				restored.Stop();
				Log.Warn("Failed to restart the metrics reporter: " + Util.GetErrorMessage(e));
			}
		}

		private void DisposeNewWriter(bool newWriter, MetricsWriter writer)
		{
			if (newWriter)
			{
				Cleanup(writer.Dispose, "candidate metrics writer");
			}
		}

		private void StopDelivery()
		{
			MetricsReporter reporter = Reporter;
			Reporter = null;
			MetricsWriter writer = FileWriter;
			FileWriter = null;
			slots = Array.Empty<ExporterSlot>();
			reporter?.Stop();

			if (writer != null)
			{
				Cleanup(writer.Dispose, "metrics writer");
			}
		}

		private static void Cleanup(Action cleanup, string description)
		{
			try
			{
				cleanup();
			}
			catch (Exception e)
			{
				Log.Warn("Failed to dispose " + description + ": " + Util.GetErrorMessage(e));
			}
		}

		private static bool DeliveryEquals(MetricsPolicy left, MetricsPolicy right)
		{
			if (left.ResolveExporterMode() != right.ResolveExporterMode() ||
				left.ReportDir != right.ReportDir ||
				left.ReportSizeLimit != right.ReportSizeLimit ||
				left.LatencyUnit != right.LatencyUnit ||
				left.LatencyColumns != right.LatencyColumns ||
				left.LatencyShift != right.LatencyShift ||
				left.Exporters.Count != right.Exporters.Count)
			{
				return false;
			}

			for (int i = 0; i < left.Exporters.Count; i++)
			{
				if (!ReferenceEquals(left.Exporters[i], right.Exporters[i]))
				{
					return false;
				}
			}
			return true;
		}

		// ---- Export ----

		private void ExportCycle()
		{
			ExportSnapshot(BuildSnapshot(null, true), false);
		}

		private void ExportSnapshot(MetricsSnapshot snapshot, bool final)
		{
			ExporterSlot[] current = slots;

			if (current.Length == 0)
			{
				return;
			}

			bool allSucceeded = true;
			MetricsManager previous = exportingManager;
			exportingManager = this;

			try
			{
				foreach (ExporterSlot slot in current)
				{
					allSucceeded &= slot.Export(snapshot, final);
				}
			}
			finally
			{
				exportingManager = previous;
			}

			if (allSucceeded)
			{
				snapshot.Departures?.Store?.AcknowledgeDepartures(snapshot.Departures);
			}
		}

		// ---- Snapshots ----

		private string ResolveFileAppId(string appId, bool overrideAppId)
		{
			string fileAppId = overrideAppId ? appId : cluster.appId;

			if (string.IsNullOrEmpty(fileAppId) && cluster.user?.Length > 0)
			{
				fileAppId = ByteUtil.Utf8ToString(cluster.user, 0, cluster.user.Length);
			}
			return fileAppId ?? string.Empty;
		}

		internal MetricsSnapshot BuildSnapshot(
			bool? metricsEnabledOverride = null,
			bool reporterSnapshot = false)
		{
			MetricsStoreSnapshot view = ReadStoreSnapshot(
				reporterSnapshot ? reporterProcessSampler : pullProcessSampler);

			if (view == null)
			{
				return BuildUncollectedSnapshot();
			}

			MetricsRuntimeView runtime = view.Runtime;
			Dictionary<string, MetricsRuntimeNodeView> runtimeNodes =
				runtime.Nodes.ToDictionary(node => node.Name, StringComparer.Ordinal);
			List<NodeMetricsSnapshot> nodes = new(runtimeNodes.Count);
			Dictionary<string, NodeMetricsSnapshot> nodesByName =
				new(runtimeNodes.Count, StringComparer.Ordinal);

			foreach (KeyValuePair<string, MetricsRuntimeNodeView> entry in
				runtimeNodes.OrderBy(entry => entry.Key, StringComparer.Ordinal))
			{
				if (!view.Nodes.TryGetValue(entry.Key, out MetricsNodeView nodeView))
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

			MetricsDepartureCapture departures = view.Departures ?? MetricsDepartureCapture.Empty;
			List<DepartedEntry> visibleDepartures = departures.Nodes
				.Where(departed => !runtimeNodes.ContainsKey(departed.Name))
				.ToList();
			List<NodeMetricsSnapshot> departedNodes = new(visibleDepartures.Count);

			foreach (DepartedEntry departed in visibleDepartures)
			{
				MetricsNodeFile departedFile = departed.File ?? MetricsNodeFile.Empty;
				departedNodes.Add(BuildNodeSnapshot(
					departed.View,
					new MetricsRuntimeNodeView(
						departed.Name,
						departed.Address,
						departed.Port,
						0,
						0,
						departed.ErrorRate,
						departedFile.SyncConnections,
						departedFile.AsyncConnections,
						false,
						departedFile),
					view.OperationalEnabled));
			}
			MetricsFileFields file = BuildFileFields(runtime.FileAppId, runtime.CpuPercent, runtime.FileMemoryBytes);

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
						GetLatency(view.CallLatency, Latency.LatencyType.READ),
						GetLatency(view.CallLatency, Latency.LatencyType.WRITE),
						GetLatency(view.CallLatency, Latency.LatencyType.BATCH),
						GetLatency(view.CallLatency, Latency.LatencyType.QUERY))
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
				view.OperationalEnabled ? view.QueryServersConcurrent : 0,
				view.OperationalEnabled ? view.QueryAbandoned : 0,
				view.OperationalEnabled ? runtime.CpuPercent : 0,
				view.OperationalEnabled ? runtime.MemoryBytes : 0,
				view.OperationalEnabled ? view.TendDuration : null);
			UsageMetricsSnapshot usageSnapshot = view.UsageEnabled
				? new UsageMetricsSnapshot(view.ApiBlocking, view.ApiDeferred, view.ApiBackground)
				: UsageMetricsSnapshot.Empty;

			MetricsSnapshot frozen = frozenSnapshot;

			if (!cluster.MetricsEnabled && frozen != null)
			{
				file = frozen.File;
				fileNodes = frozen.FileNodes;
			}

			return new MetricsSnapshot(
				new DateTimeOffset(DateTime.SpecifyKind(runtime.Timestamp, DateTimeKind.Utc)),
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
				departures.PossiblyTruncated,
				file,
				fileNodes,
				departures);
		}

		private MetricsSnapshot BuildUncollectedSnapshot()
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

			pullProcessSampler.Read(
				out double cpuPercent,
				out _,
				out long fileMemoryBytes);
			MetricsFileFields file = BuildFileFields(
				GetUnpublishedFileAppId(),
				cpuPercent,
				fileMemoryBytes);
			MetricsSnapshot frozen = frozenSnapshot;

			if (!cluster.MetricsEnabled && frozen != null)
			{
				file = frozen.File;
				fileNodes = new List<NodeMetricsSnapshot>(frozen.FileNodes);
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
				if (node.MetricsRetired)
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

		private string GetUnpublishedFileAppId()
		{
			string appId = cluster.appId;

			if (appId == null && cluster.user?.Length > 0)
			{
				appId = ByteUtil.Utf8ToString(cluster.user, 0, cluster.user.Length);
			}
			return appId ?? string.Empty;
		}

		private MetricsFileFields BuildFileFields(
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


		internal MetricsStoreSnapshot ReadStoreSnapshot(MetricsProcessSampler processSampler)
		{
			MetricsStore current = store;

			if (current.Settings.AppId == null)
			{
				// No cluster published the store: metrics were never enabled.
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
			MetricsStoreSnapshot view = current.Read();
			MetricsSettings settings = view.Config;
			double cpuPercent = 0;
			long memoryBytes = 0;
			long fileMemoryBytes = 0;

			if (!current.Frozen || ReferenceEquals(processSampler, reporterProcessSampler))
			{
				(processSampler ?? pullProcessSampler).Read(
					out cpuPercent,
					out memoryBytes,
					out fileMemoryBytes);
			}
			else if (settings.OperationalEnabled)
			{
				cpuPercent = frozenCpuPercent;
				memoryBytes = frozenMemoryBytes;
			}
			ThreadPool.GetMaxThreads(
				out int workerThreadsMax,
				out int completionPortThreadsMax);
			ThreadPool.GetAvailableThreads(
				out int workerThreads,
				out int completionPortThreads);

			return view with
			{
				Runtime = new MetricsRuntimeView(
					DateTime.UtcNow,
					"csharp",
					cluster.client.clientVersion,
					cluster.clusterName ?? string.Empty,
					settings.AppId,
					settings.FileAppId,
					settings.Labels,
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
					Array.AsReadOnly(allNodes.ToArray()))
			};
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
