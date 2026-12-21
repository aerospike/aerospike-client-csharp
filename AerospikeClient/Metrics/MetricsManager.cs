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

namespace Aerospike.Client
{
	/// <summary>
	/// Owns the metrics store, delivery (reporter, writer, exporters), the listener transitions
	/// and the snapshot builder of one cluster.
	/// <para>
	/// Lock order: <c>LifecycleLock</c>, then the cluster <c>listenerLock</c>, then
	/// <c>slotsLock</c>, then the store locks. A snapshot build takes none of the first three.
	/// The reporter thread never calls enable, disable, reconfigure or close.
	/// </para>
	/// </summary>
	internal sealed class MetricsManager
	{
		/// <summary>
		/// One exporter and its failure state. After <see cref="FailureThreshold"/> consecutive
		/// failures the exporter is skipped, and it is offered again on every
		/// <see cref="RetryEvery"/>th cycle until one export succeeds. A failed retry suspends it
		/// again at once.
		/// </summary>
		internal sealed class ExporterSlot
		{
			internal const int FailureThreshold = 3;
			internal const int RetryEvery = 10;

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
								suspendRemaining = RetryEvery - 1;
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
		// Orders a fast-path publish of slots against the end of an export cycle, so an exporter
		// added during the cycle is in the targets of CompleteDepartures. No user code runs under it.
		private readonly object slotsLock = new();
		private readonly Dictionary<IMetricsExporter, ExporterSlot> slotsByExporter =
			new(ReferenceEqualityComparer.Instance);
		// Exporters of AddMetricsExporter. They last until the client closes. Both fields are
		// guarded by LifecycleLock.
		private IMetricsExporter[] registeredExporters = Array.Empty<IMetricsExporter>();
		private bool closed;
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
		/// Register an exporter for the life of the client. It runs when the exporter setting of
		/// the policy lets registered exporters run, whether metrics are on or off.
		/// </summary>
		internal void AddExporter(IMetricsExporter exporter)
		{
			RejectLifecycleFromExporter();

			if (exporter == null)
			{
				throw new AerospikeException(
					ResultCode.PARAMETER_ERROR,
					"Metrics exporter is required.");
			}

			lock (LifecycleLock)
			{
				if (closed)
				{
					Log.Warn("AddMetricsExporter is ignored: the client is closed.");
					return;
				}

				IMetricsExporter[] previous = registeredExporters;

				if (Array.Exists(previous, item => ReferenceEquals(item, exporter)))
				{
					return;
				}
				registeredExporters = [.. previous, exporter];

				if (!cluster.MetricsEnabled)
				{
					return;
				}

				try
				{
					MetricsPolicy candidate = cluster.BuildMetricsCandidate();

					if (!TryPublishExporters(candidate))
					{
						Apply(candidate, callListener: false);
					}
				}
				catch
				{
					registeredExporters = previous;
					throw;
				}
			}
		}

		/// <summary>
		/// The policy of the source with the registered exporters added after its own. The merge
		/// comes before the configuration overlay, because the overlay picks the default exporter
		/// mode from the exporter list.
		/// </summary>
		internal MetricsPolicy WithRegistry(MetricsPolicy source)
		{
			IMetricsExporter[] registered = registeredExporters;

			if (registered.Length == 0)
			{
				return source;
			}

			MetricsPolicy merged = new(source);

			foreach (IMetricsExporter exporter in registered)
			{
				merged.AddExporter(exporter);
			}
			return merged;
		}

		/// <summary>
		/// Add exporters to a running delivery without a reporter restart. It works only when
		/// the exporter list is the one change and a reporter runs: the reporter reads the slot
		/// array once per cycle, so a cycle in flight keeps the old array and the next cycle
		/// reads the new one.
		/// </summary>
		private bool TryPublishExporters(MetricsPolicy candidate)
		{
			MetricsPolicy active = cluster.MetricsPolicy;

			if (Reporter == null ||
				active == null ||
				!DeliverySettingsEqual(active, candidate) ||
				!SessionSettingsEqual(active, candidate))
			{
				return false;
			}

			candidate.Validate();
			MetricsExporterMode mode = candidate.ResolveExporterMode();
			bool wantsWriter = WantsFileWriter(candidate, mode) &&
				!string.IsNullOrEmpty(candidate.ReportDir);

			if (mode != MetricsExporterMode.Custom || wantsWriter != (FileWriter != null))
			{
				return false;
			}

			List<IMetricsExporter> targets = new(candidate.Exporters);

			if (wantsWriter)
			{
				targets.Add(FileWriter);
			}

			ExporterSlot[] created = CreateSlots(targets);

			lock (cluster.listenerLock)
			{
				lock (slotsLock)
				{
					slots = created;
				}
				cluster.MetricsPolicy = candidate;
			}
			return true;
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
			IConfigurationData candidateConfig,
			IConfigurationData previousConfig,
			string appId)
		{
			// Built under the lifecycle lock, so an exporter that AddMetricsExporter registered
			// a moment ago stays in the targets.
			MetricsPolicy candidate = cluster.BuildMetricsPolicy(
				cluster.MetricsPolicyBase,
				candidateConfig);
			MetricsPolicy previous = cluster.MetricsPolicy;
			candidate.restartRequired = previous != null &&
				(candidate.LatencyColumns != previous.LatencyColumns ||
				candidate.LatencyShift != previous.LatencyShift ||
				candidate.LatencyUnit != previous.LatencyUnit);
			bool desiredEnabled = cluster.MetricsEnabled;
			bool? fileState = candidateConfig.GetMetricsFileState();

			if (fileState.HasValue)
			{
				desiredEnabled = fileState.Value;
			}
			else if (previousConfig.MetricsOwnedByFile())
			{
				// The removed section owned the state, so metrics stop.
				desiredEnabled = false;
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
			// mark as delivered or export a departed line that the final export also sends.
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
				// The client does not close the registered exporters (spec 3.6).
				closed = true;
				registeredExporters = Array.Empty<IMetricsExporter>();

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
			store.RetireNode(ReadRuntime(node, true));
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

			if (mode == MetricsExporterMode.Custom)
			{
				targets.AddRange(policy.Exporters);
			}

			if (WantsFileWriter(policy, mode) && !string.IsNullOrEmpty(policy.ReportDir))
			{
				bool reuseWriter =
					previousWriter != null &&
					previousPolicy != null &&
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

			bool unchanged =
				previousPolicy != null &&
				DeliveryEquals(previousPolicy, policy) &&
				(targets.Count == 0
					? previousReporter == null
					: previousReporter != null &&
						(writer == null || ReferenceEquals(previousWriter, writer)));
			return !unchanged;
		}

		/// <summary>
		/// The file writer runs in File mode. When the exporter is omitted and exporters are
		/// registered, it also runs if the user set the report directory.
		/// </summary>
		private static bool WantsFileWriter(MetricsPolicy policy, MetricsExporterMode mode) =>
			mode == MetricsExporterMode.File ||
			(mode == MetricsExporterMode.Custom &&
				policy.ExporterOmitted &&
				policy.ReportDirExplicit);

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
			if (!DeliverySettingsEqual(left, right) ||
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

		/// <summary>
		/// Every delivery setting except the exporter list.
		/// </summary>
		private static bool DeliverySettingsEqual(MetricsPolicy left, MetricsPolicy right) =>
			left.ResolveExporterMode() == right.ResolveExporterMode() &&
			left.ExporterOmitted == right.ExporterOmitted &&
			left.ReportDirExplicit == right.ReportDirExplicit &&
			left.ReportDir == right.ReportDir &&
			left.ReportSizeLimit == right.ReportSizeLimit &&
			left.LatencyUnit == right.LatencyUnit &&
			left.LatencyColumns == right.LatencyColumns &&
			left.LatencyShift == right.LatencyShift;

		/// <summary>
		/// The settings that a reconfigure applies to the session and the listener. A change in
		/// one of them needs the full apply, so the exporter-only publish must not skip it.
		/// </summary>
		private static bool SessionSettingsEqual(MetricsPolicy left, MetricsPolicy right)
		{
			if (left.ExportInterval != right.ExportInterval ||
				left.Interval != right.Interval ||
				left.OperationalEnabled != right.OperationalEnabled ||
				left.UsageEnabled != right.UsageEnabled ||
				!ReferenceEquals(left.Listener, right.Listener) ||
				left.Sampler.Range != right.Sampler.Range ||
				left.Sampler.Threshold != right.Sampler.Threshold)
			{
				return false;
			}

			if (left.labels == null || right.labels == null)
			{
				return left.labels == right.labels;
			}
			return left.labels.Count == right.labels.Count &&
				left.labels.All(pair =>
					right.labels.TryGetValue(pair.Key, out string value) &&
					value == pair.Value);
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

			MetricsDepartureCapture capture = snapshot.Departures;
			object[] targets = new object[current.Length];
			MetricsManager previous = exportingManager;
			exportingManager = this;

			try
			{
				// Each exporter gets the departed nodes that it has not exported yet, and moves
				// its own mark after a good export. A skipped or failed exporter keeps its mark.
				for (int i = 0; i < current.Length; i++)
				{
					object key = ProgressKey(current[i].Exporter);
					targets[i] = key;

					if (current[i].Export(snapshot.ForExporter(key), final))
					{
						capture?.Store?.MarkDeparturesDelivered(key, capture);
					}
				}
			}
			finally
			{
				exportingManager = previous;
			}

			if (capture?.Store == null)
			{
				return;
			}

			// An exporter added during the cycle has no mark yet, so it counts as mark 0 and
			// keeps the entries pending until it had them.
			lock (slotsLock)
			{
				ExporterSlot[] latest = slots;

				if (!ReferenceEquals(latest, current))
				{
					List<object> keys = new(targets);

					foreach (ExporterSlot slot in latest)
					{
						object key = ProgressKey(slot.Exporter);

						if (!keys.Any(known => ReferenceEquals(known, key)))
						{
							keys.Add(key);
						}
					}
					targets = keys.ToArray();
				}
				capture.Store.CompleteDepartures(targets);
			}
		}

		/// <summary>
		/// The built-in file writer keeps one key when a reload builds a new writer object.
		/// </summary>
		private object ProgressKey(IMetricsExporter exporter)
		{
			return ReferenceEquals(exporter, FileWriter) ? MetricsStore.FileWriterKey : exporter;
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

		/// <summary>
		/// Build a snapshot from the store and the node objects. It takes no lifecycle lock.
		/// </summary>
		internal MetricsSnapshot BuildSnapshot(
			bool? metricsEnabledOverride = null,
			bool reporterSnapshot = false)
		{
			MetricsStore current = store;
			MetricsSettings settings = current.Settings;

			if (settings.AppId == null)
			{
				// No cluster published the store: metrics were never enabled.
				return BuildUncollectedSnapshot();
			}

			List<(NodeMetricsSnapshot Runtime, bool Active)> arrayNodes =
				ReadArrayNodes(cluster.Nodes);
			MetricsDepartureCapture departures = current.CaptureNodes(
				out Dictionary<string, NodeMetrics> live);
			MetricsHistogramShape shape = settings.Shape;
			bool operational = settings.OperationalEnabled;
			List<NodeMetricsSnapshot> nodes = new(arrayNodes.Count);
			List<NodeMetricsSnapshot> fileNodes = new(arrayNodes.Count);
			Dictionary<string, NodeMetricsSnapshot> activeByName =
				new(arrayNodes.Count, StringComparer.Ordinal);
			int connectionsInUse = 0;
			int connectionsInPool = 0;

			foreach ((NodeMetricsSnapshot runtime, bool active) in arrayNodes)
			{
				if (!active)
				{
					continue;
				}
				live.TryGetValue(runtime.Name, out NodeMetrics entry);
				// An entry that recorded nothing reads like a node without an entry.
				NodeMetricsSnapshot node = entry == null || entry.IsEmpty(shape)
					? runtime
					: entry.Snapshot(runtime, shape, operational);
				nodes.Add(node);
				activeByName[runtime.Name] = node;
				connectionsInUse += runtime.Connections.InUse;
				connectionsInPool += runtime.Connections.InPool;
			}
			nodes.Sort((left, right) => string.CompareOrdinal(left.Name, right.Name));

			foreach ((NodeMetricsSnapshot runtime, bool active) in arrayNodes)
			{
				if (activeByName.TryGetValue(runtime.Name, out NodeMetricsSnapshot node))
				{
					fileNodes.Add(node);
				}
				else
				{
					live.TryGetValue(runtime.Name, out NodeMetrics entry);
					fileNodes.Add(entry == null
						? runtime
						: entry.Snapshot(runtime, shape, operational));
				}
			}

			// A departed name that is also in the node array is hidden: the array is
			// published before the added nodes attach to the store. A hidden entry stays
			// pending, so no exporter marks it as delivered until the name leaves the array.
			List<DepartedEntry> visibleDeparted = departures.Nodes
				.Where(departed => !activeByName.ContainsKey(departed.Name))
				.ToList();
			departures.LimitToVisible(
				new HashSet<string>(
					visibleDeparted.Select(departed => departed.Name),
					StringComparer.Ordinal));
			List<NodeMetricsSnapshot> departedNodes = visibleDeparted
				.Select(departed => departed.Final.Snapshot(departed.Runtime, shape, operational))
				.ToList();

			MetricsProcessSampler sampler =
				reporterSnapshot ? reporterProcessSampler : pullProcessSampler;
			double cpuPercent = 0;
			long memoryBytes = 0;
			long fileMemoryBytes = 0;

			if (!current.Frozen || reporterSnapshot)
			{
				sampler.Read(out cpuPercent, out memoryBytes, out fileMemoryBytes);
			}
			else if (operational)
			{
				cpuPercent = frozenCpuPercent;
				memoryBytes = frozenMemoryBytes;
			}
			MetricsFileFields file = BuildFileFields(settings.FileAppId, cpuPercent, fileMemoryBytes);
			MetricsSnapshot frozen = frozenSnapshot;

			if (!cluster.MetricsEnabled && frozen != null)
			{
				file = frozen.File;
				fileNodes = new List<NodeMetricsSnapshot>(frozen.FileNodes);
			}

			return new MetricsSnapshot(
				DateTimeOffset.UtcNow,
				metricsEnabledOverride ?? cluster.MetricsEnabled,
				operational,
				settings.UsageEnabled,
				"csharp",
				cluster.client.clientVersion,
				cluster.clusterName ?? string.Empty,
				settings.AppId,
				settings.Labels,
				shape.Unit,
				shape.Columns,
				shape.Shift,
				current.ReadCluster(
					settings,
					connectionsInUse,
					connectionsInPool,
					nodes.Count,
					cluster.GetRecoverQueueSize(),
					cpuPercent,
					memoryBytes),
				current.ReadUsage(settings),
				nodes,
				departedNodes,
				departures.PossiblyTruncated,
				file,
				fileNodes,
				departures);
		}

		private MetricsSnapshot BuildUncollectedSnapshot()
		{
			List<(NodeMetricsSnapshot Runtime, bool Active)> arrayNodes =
				ReadArrayNodes(cluster.Nodes);
			List<NodeMetricsSnapshot> nodeSnapshots = new(arrayNodes.Count);
			List<NodeMetricsSnapshot> fileNodes = new(arrayNodes.Count);
			int connectionsInUse = 0;
			int connectionsInPool = 0;

			foreach ((NodeMetricsSnapshot runtime, bool active) in arrayNodes)
			{
				fileNodes.Add(runtime);

				if (active)
				{
					nodeSnapshots.Add(runtime);
					connectionsInUse += runtime.Connections.InUse;
					connectionsInPool += runtime.Connections.InPool;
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

		/// <summary>
		/// The values of a node that its metrics object does not hold: identity, gauges and the
		/// always-on file members. A departed node has no connection gauges.
		/// </summary>
		private static NodeMetricsSnapshot ReadRuntime(Node node, bool departed)
		{
			ConnectionStats sync = node.GetConnectionStats();
			ConnectionStats async = node is AsyncNode asyncNode
				? asyncNode.GetAsyncConnectionStats()
				: new ConnectionStats(0, 0, 0, 0);
			return new NodeMetricsSnapshot(
				node.Name,
				node.address.Address.ToString(),
				node.address.Port,
				node.GetErrorRate(),
				departed
					? null
					: new ConnectionMetricsSnapshot(
						sync.inUse + async.inUse,
						sync.inPool + async.inPool),
				null,
				null,
				sync,
				async,
				node.GetFileNamespaces());
		}

		/// <summary>
		/// Read every node of the array, active or not, in array order. A retired node is
		/// listed as a departed line only.
		/// </summary>
		private static List<(NodeMetricsSnapshot Runtime, bool Active)> ReadArrayNodes(
			Node[] nodeArray)
		{
			List<(NodeMetricsSnapshot Runtime, bool Active)> result = new(nodeArray.Length);

			foreach (Node node in nodeArray)
			{
				if (!node.MetricsRetired)
				{
					result.Add((ReadRuntime(node, false), node.Active));
				}
			}
			return result;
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
	}
}
