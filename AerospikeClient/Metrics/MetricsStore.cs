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

using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using static Aerospike.Client.Latency;

namespace Aerospike.Client
{
	internal sealed class MetricsStore
	{
		private const int MaximumDepartureNames = 256;

		private readonly ConcurrentDictionary<string, NodeMetrics> nodes =
			new(StringComparer.Ordinal);
		private readonly object departedLock = new();
		private readonly Dictionary<string, DepartedEntry> departed =
			new(StringComparer.Ordinal);
		private long departureRevision;
		private long departureTruncationGeneration;
		private volatile MetricsSettings config;
		private readonly IMetricsRandom random;
		private readonly object createLock = new();
		private volatile bool frozen;
		private long commandCount;
		private long commandRetries;
		private long delayQueueTimeouts;
		private long clientTimeouts;
		private long serverTimeouts;
		private long batchPartialFailures;
		private long invalidNodes;
		private long connectionOpenFailures;
		private long connectionTlsFailures;
		private long connectionAuthFailures;
		private long connectionsOpened;
		private long connectionsClosed;
		private long recoverEnqueued;
		private long recoverCompleted;
		private long recoverAborted;
		private long timeoutImmediate;
		private long queryRecordsQueued;
		private long queryServersConcurrent;
		private long queryAbandoned;
		private long apiBlocking;
		private long apiDeferred;
		private long apiBackground;

		internal readonly IMetricsClock Clock;
		internal readonly DateTimeOffset StartedAt;
		private volatile LatencyBuckets[] callLatency;
		private volatile LatencyBuckets tendDuration;

		/// <summary>
		/// A frozen store ignores every write and every new call. A call or attempt that holds a
		/// frozen store can complete without effect, so no registry of open calls exists.
		/// </summary>
		internal bool Frozen => frozen;
		internal bool OperationalEnabled => !frozen && config.OperationalEnabled;

		internal MetricsSettings Settings => config;

		internal MetricsStore(
			MetricsPolicy policy,
			IMetricsClock clock = null,
			IMetricsRandom random = null,
			bool active = true,
			string fileAppId = null)
		{
			StartedAt = DateTimeOffset.UtcNow;
			config = new MetricsSettings(policy, fileAppId: fileAppId);
			callLatency = config.Shape.CreateBucketsPerType();
			Clock = clock ?? SystemMetricsClock.Instance;
			this.random = random ?? ThreadMetricsRandom.Instance;
			tendDuration = config.Shape.CreateBuckets();
			frozen = !active;
		}

		internal void Freeze()
		{
			frozen = true;
		}

		/// <summary>
		/// Apply a policy to the running store. A shape change replaces every histogram with an
		/// empty one of the new shape and keeps every scalar. The new configuration is published
		/// last, so a reader that sees it also sees matching histogram shapes. This cannot fail:
		/// the fallible steps (listener, reporter) run before it.
		/// </summary>
		internal MetricsSettings ApplyPolicy(MetricsPolicy policy)
		{
			return Reshape(CreateSettings(
				policy,
				config.AppId == null ? null : config.FileAppId));
		}

		/// <summary>
		/// Build the settings of a policy change. It changes nothing in the store. A null
		/// <paramref name="fileAppId"/> means that no cluster has published the settings.
		/// </summary>
		internal MetricsSettings CreateSettings(MetricsPolicy policy, string fileAppId = null)
		{
			MetricsSettings current = config;
			return new MetricsSettings(
				policy,
				current.PolicyGeneration + 1,
				current.Shape,
				fileAppId);
		}

		internal MetricsSettings Reshape(MetricsSettings replacement)
		{
			lock (createLock)
			{
				MetricsHistogramShape shape = replacement.Shape;

				if (config.Shape != shape)
				{
					callLatency = shape.CreateBucketsPerType();
					tendDuration = shape.CreateBuckets();

					foreach (NodeMetrics entry in nodes.Values)
					{
						entry.Reshape(shape);
					}
				}
				config = replacement;
				return replacement;
			}
		}

		private bool Sample(MetricsSettings current)
		{
			if (current.SampleThreshold == 0)
			{
				return false;
			}
			return current.SampleThreshold == current.SampleRange ||
				(random.NextUInt64() % current.SampleRange) < current.SampleThreshold;
		}

		/// <summary>
		/// The metrics of a node name for this session. One object serves every node of that
		/// name. A name that departed earlier continues from its final copy (a rejoin).
		/// </summary>
		internal NodeMetrics GetOrAddNode(string name)
		{
			name ??= string.Empty;

			if (nodes.TryGetValue(name, out NodeMetrics existing))
			{
				return existing;
			}

			lock (createLock)
			{
				if (nodes.TryGetValue(name, out existing))
				{
					return existing;
				}

				NodeMetrics created = new(this, config.Shape);

				lock (departedLock)
				{
					if (departed.Remove(name, out DepartedEntry copy))
					{
						created.AddFrom(copy.Final);
					}
				}
				nodes[name] = created;
				return created;
			}
		}

		/// <summary>
		/// The private metrics of a node that is not yet admitted. Nothing registers them.
		/// </summary>
		internal NodeMetrics CreateDetached()
		{
			return new NodeMetrics(this, config.Shape, true);
		}

		/// <summary>
		/// Admit a node: merge its private metrics into the object of its name and
		/// switch the node to that object. The node is bound first, so a write between the
		/// two steps reaches the entry and not nothing. The private object moves out of the node
		/// with one exchange, so a concurrent <c>Node.Close()</c> and this call cannot both use
		/// it. A write that read the private object before the exchange and writes after the
		/// merge is lost (a bounded limitation of rule 12).
		/// </summary>
		internal NodeMetrics AdmitNode(Node node)
		{
			NodeMetrics entry = GetOrAddNode(node.Name);

			// The node belongs to this session now. A retire mark from an earlier session
			// does not apply.
			node.ClearMetricsRetired();
			node.BindMetrics(entry);
			NodeMetrics detached = node.TakePrivateMetrics();

			if (detached != null && ReferenceEquals(detached.Store, this))
			{
				entry.AddFrom(detached);
				Interlocked.Add(ref connectionsOpened, detached.OpenedCount);
				Interlocked.Add(ref connectionsClosed, detached.ClosedCount);
			}
			return entry;
		}

		/// <summary>
		/// A node that closes before admission hands its connection failures to the
		/// validation counters. The caller moved the private object out of the node first, so
		/// this runs at most once for a node.
		/// </summary>
		internal void AddDiscardedNodeFailures(NodeMetrics detached)
		{
			if (Frozen)
			{
				return;
			}
			detached.ReadConnectionFailures(out long open, out long tls, out long auth);
			Interlocked.Add(ref connectionOpenFailures, open);
			Interlocked.Add(ref connectionTlsFailures, tls);
			Interlocked.Add(ref connectionAuthFailures, auth);
		}

		/// <summary>
		/// The object that receives the node-level writes of a node. A node that is bound to
		/// this store writes to its own object. A retired object ignores the writes itself. A node
		/// that closed before admission has no object and no target: a write must not create a
		/// live entry or take a pending departed line. Any other node that is not bound to this
		/// store writes to the object of its name.
		/// </summary>
		private NodeMetrics ResolveNode(Node node)
		{
			NodeMetrics bound = node.GetMetrics();

			if (bound != null && ReferenceEquals(bound.Store, this))
			{
				return bound;
			}

			if (bound == null && !node.Active)
			{
				return null;
			}
			return GetOrAddNode(node.Name);
		}

		/// <summary>
		/// Retire the object of a node name and keep a copy of its final values in the departed
		/// map. A write that reaches the retired object later is ignored. The copy seeds a node
		/// of the same name that joins later. It is exported once, then it stays as a seed until
		/// the map needs the space. <paramref name="runtime"/> holds the values of the node
		/// that its object does not (address, port, error rate, file-only members).
		/// </summary>
		internal void RetireNode(NodeMetricsSnapshot runtime)
		{
			string name = runtime.Name;

			lock (createLock)
			{
				if (!nodes.TryGetValue(name, out NodeMetrics entry))
				{
					return;
				}

				MetricsSettings current = config;
				NodeMetrics final = entry.RetireAndCopy(current.Shape);

				if (final == null)
				{
					return;
				}
				nodes.TryRemove(name, out _);

				lock (departedLock)
				{
					if (departed.Count >= MaximumDepartureNames)
					{
						DepartedEntry reusable = departed.Values
							.Where(candidate => !candidate.Pending)
							.OrderBy(candidate => candidate.Revision)
							.FirstOrDefault();

						if (reusable == null)
						{
							departureTruncationGeneration++;
							return;
						}
						departed.Remove(reusable.Name);
					}

					departed[name] = new DepartedEntry(name)
					{
						Final = final,
						Runtime = runtime,
						Revision = ++departureRevision,
						Pending = true
					};
				}
			}
		}

		internal MetricsDepartureCapture CaptureDepartures()
		{
			lock (departedLock)
			{
				List<DepartedEntry> pending = new();
				List<(string Name, long Revision)> revisions = new();

				foreach (DepartedEntry entry in departed.Values
					.Where(entry => entry.Pending)
					.OrderBy(entry => entry.Name, StringComparer.Ordinal))
				{
					pending.Add(new DepartedEntry(entry.Name)
					{
						Final = entry.Final,
						Runtime = entry.Runtime,
						Revision = entry.Revision,
						Pending = true
					});
					revisions.Add((entry.Name, entry.Revision));
				}

				return new MetricsDepartureCapture(
					this,
					pending,
					revisions,
					departureTruncationGeneration);
			}
		}

		/// <summary>
		/// Mark the entries of a good export as exported. An entry that was retired again
		/// since the capture has a newer revision and stays pending.
		/// </summary>
		internal void AcknowledgeDepartures(MetricsDepartureCapture capture)
		{
			if (capture == null || !ReferenceEquals(capture.Store, this))
			{
				return;
			}

			lock (departedLock)
			{
				foreach ((string name, long revision) in capture.Revisions)
				{
					if (departed.TryGetValue(name, out DepartedEntry entry) &&
						entry.Revision == revision)
					{
						entry.Pending = false;
					}
				}

				if (capture.TruncationGeneration != 0 &&
					capture.TruncationGeneration ==
						departureTruncationGeneration)
				{
					departureTruncationGeneration = 0;
				}
			}
		}

		internal long StartTend()
		{
			if (Frozen)
			{
				return long.MinValue;
			}
			return config.OperationalEnabled ? Clock.GetTimestamp() : 0;
		}

		internal long StartConnection()
		{
			return TryStartConnection(out long startTimestamp, out _)
				? startTimestamp
				: 0;
		}

		internal bool TryStartConnection(out long startTimestamp)
		{
			return TryStartConnection(out startTimestamp, out _);
		}

		internal bool TryStartConnection(
			out long startTimestamp,
			out MetricsSettings runtimeConfig)
		{
			if (Frozen)
			{
				startTimestamp = 0;
				runtimeConfig = null;
				return false;
			}

			runtimeConfig = config;
			startTimestamp = runtimeConfig.OperationalEnabled
				? Clock.GetTimestamp()
				: 0;
			return true;
		}

		internal void CompleteConnection(Node node, string ns, long startTimestamp)
		{
			if (!Frozen)
			{
				CompleteConnectionAdmitted(node, ns, startTimestamp, config);
			}
		}

		internal void CompleteConnectionAdmitted(
			Node node,
			string ns,
			long startTimestamp,
			MetricsSettings runtimeConfig)
		{
			if (runtimeConfig.OperationalEnabled && startTimestamp != 0)
			{
				long elapsedNanoseconds =
					Clock.GetElapsedNanoseconds(startTimestamp);
				ResolveNode(node)?.AddConnectionLatency(elapsedNanoseconds);
			}
		}

		internal void CompleteTend(long startTimestamp, int invalidCount)
		{
			if (Frozen)
			{
				return;
			}

			if (invalidCount > 0)
			{
				Interlocked.Add(ref invalidNodes, invalidCount);
			}

			if (startTimestamp != 0)
			{
				tendDuration.AddNanoseconds(
					Clock.GetElapsedNanoseconds(startTimestamp));
			}
		}

		internal void AddConnectionFailure(ConnectionFailurePhase phase, bool opening)
		{
			if (Frozen)
			{
				return;
			}
			AddConnectionFailureAdmitted(phase, opening);
		}

		internal void AddConnectionFailureAdmitted(
			ConnectionFailurePhase phase,
			bool opening)
		{
			if (!config.OperationalEnabled)
			{
				return;
			}
			AddCapturedConnectionFailureAdmitted(phase, opening);
		}

		internal void AddCapturedConnectionFailureAdmitted(
			ConnectionFailurePhase phase,
			bool opening)
		{
			if (opening)
			{
				Interlocked.Increment(ref connectionOpenFailures);
			}

			if (phase == ConnectionFailurePhase.Tls)
			{
				Interlocked.Increment(ref connectionTlsFailures);
			}
			else if (phase == ConnectionFailurePhase.Auth)
			{
				Interlocked.Increment(ref connectionAuthFailures);
			}
		}

		internal void AddNodeConnectionFailureAdmitted(
			Node node,
			ConnectionFailurePhase phase,
			bool opening)
		{
			if (!config.OperationalEnabled || node == null)
			{
				return;
			}

			NodeMetrics target = ResolveNode(node);

			if (target != null)
			{
				target.AddConnectionFailure(phase, opening);
			}
			else
			{
				// A late failure of a closed node that was never admitted has no node entry.
				// It belongs to validation. The private object of the node is empty after Close.
				AddCapturedConnectionFailureAdmitted(phase, opening);
			}
		}

		// A recovery captures its store while operational metrics are on, so these counters do
		// not check the operational flag again.
		internal void AddRecoverEnqueued()
		{
			if (!Frozen)
			{
				Interlocked.Increment(ref recoverEnqueued);
			}
		}

		internal void AddRecoverCompleted()
		{
			if (!Frozen)
			{
				Interlocked.Increment(ref recoverCompleted);
			}
		}

		internal void AddRecoverAborted()
		{
			if (!Frozen)
			{
				Interlocked.Increment(ref recoverAborted);
			}
		}

		internal void AddImmediateTimeout()
		{
			if (!Frozen && config.OperationalEnabled)
			{
				Interlocked.Increment(ref timeoutImmediate);
			}
		}

		internal void AddQueryRecordsQueued(int delta)
		{
			if (!Frozen)
			{
				Interlocked.Add(ref queryRecordsQueued, delta);
			}
		}

		internal void AddQueryServersConcurrent(int delta)
		{
			if (!Frozen)
			{
				Interlocked.Add(ref queryServersConcurrent, delta);
			}
		}

		internal void AddQueryAbandoned()
		{
			if (!Frozen)
			{
				Interlocked.Increment(ref queryAbandoned);
			}
		}

		internal void AddConnectionOpened(Node node)
		{
			if (!Frozen)
			{
				AddConnectionOpenedAdmitted(node);
			}
		}

		internal void AddConnectionOpenedAdmitted(Node node)
		{
			NodeMetrics target = ResolveNode(node);

			// A node that is not admitted keeps its opens in its private object. They reach the
			// cluster counters when the node is admitted.
			if (target?.Detached != true)
			{
				Interlocked.Increment(ref connectionsOpened);
			}
			target?.AddOpened();
		}

		internal void AddConnectionClosed(Node node)
		{
			if (!Frozen)
			{
				NodeMetrics target = ResolveNode(node);

				if (target?.Detached != true)
				{
					Interlocked.Increment(ref connectionsClosed);
				}
				target?.AddClosed();
			}
		}

		internal void AddPoolExhausted(Node node)
		{
			if (!Frozen && config.OperationalEnabled)
			{
				ResolveNode(node)?.AddPoolExhausted();
			}
		}

		internal void AddUsage(ApiExecutionMode mode)
		{
			if (Frozen)
			{
				return;
			}
			AddUsageAdmitted(mode, config);
		}

		private void AddUsageAdmitted(
			ApiExecutionMode mode,
			MetricsSettings current)
		{
			if (!current.UsageEnabled)
			{
				return;
			}

			switch (mode)
			{
				case ApiExecutionMode.Blocking:
					Interlocked.Increment(ref apiBlocking);
					break;

				case ApiExecutionMode.Deferred:
					Interlocked.Increment(ref apiDeferred);
					break;

				case ApiExecutionMode.Background:
					Interlocked.Increment(ref apiBackground);
					break;
			}
		}

		/// <summary>
		/// Start an API call. It returns <see cref="MetricsCall.Unsampled"/> when the call is not
		/// sampled, so an unsampled call allocates nothing.
		/// </summary>
		internal MetricsCall BeginCall(
			MetricsOperation operation,
			ApiExecutionMode mode)
		{
			if (operation == MetricsOperation.Uninstrumented || Frozen)
			{
				return MetricsCall.Unsampled;
			}

			MetricsSettings current = config;

			// A CountOnly call is not a data command, so it adds no usage.
			if (operation != MetricsOperation.CountOnly)
			{
				AddUsageAdmitted(mode, current);
			}

			if (!current.OperationalEnabled || !Sample(current))
			{
				return MetricsCall.Unsampled;
			}

			Interlocked.Increment(ref commandCount);
			return new MetricsCall(this, operation, mode);
		}

		/// <summary>
		/// Start the call of one command that runs outside an API scope. The command samples
		/// itself and counts itself when it is a point command. A query always gets a call,
		/// because its gauges do not depend on sampling.
		/// </summary>
		internal MetricsCall BeginCommandCall(LatencyType type)
		{
			MetricsSettings current = config;

			if (Frozen || !current.OperationalEnabled)
			{
				return MetricsCall.Unsampled;
			}

			bool sampled = Sample(current);

			if (sampled && (type == LatencyType.READ || type == LatencyType.WRITE))
			{
				Interlocked.Increment(ref commandCount);
			}

			return sampled || type == LatencyType.QUERY
				? new MetricsCall(this, sampled, type == LatencyType.QUERY)
				: MetricsCall.Unsampled;
		}

		/// <summary>
		/// Start the call of a coordinator that runs outside an API scope. It counts one command
		/// when it is sampled.
		/// </summary>
		internal MetricsCall BeginCountOnlyCall()
		{
			MetricsSettings current = config;

			if (Frozen || !current.OperationalEnabled || !Sample(current))
			{
				return MetricsCall.Unsampled;
			}

			Interlocked.Increment(ref commandCount);
			return new MetricsCall(this, true, false);
		}

		/// <summary>
		/// Start the query gauges of a query that runs outside an API scope.
		/// </summary>
		internal MetricsCall BeginQueryCall()
		{
			return !Frozen && config.OperationalEnabled
				? new MetricsCall(this, false, true)
				: null;
		}

		internal void AddCommandRetry()
		{
			if (!Frozen)
			{
				Interlocked.Increment(ref commandRetries);
			}
		}

		internal void AddDelayQueueTimeout()
		{
			if (!Frozen && config.OperationalEnabled)
			{
				Interlocked.Increment(ref delayQueueTimeouts);
			}
		}

		internal void AddTimeout(bool client)
		{
			if (Frozen)
			{
				return;
			}
			AddTimeoutAdmitted(client);
		}

		internal void AddTimeoutAdmitted(bool client)
		{
			if (client)
			{
				Interlocked.Increment(ref clientTimeouts);
			}
			else
			{
				Interlocked.Increment(ref serverTimeouts);
			}
		}

		internal void RecordAttemptSuccess(
			Node node,
			string ns,
			IReadOnlyList<string> namespaces,
			string bytesNamespace,
			LatencyType type,
			long elapsedNanoseconds,
			long bytesIn,
			long bytesOut)
		{
			if (Frozen)
			{
				return;
			}

			ResolveNode(node)?.RecordSuccess(
				ns,
				namespaces,
				bytesNamespace,
				type,
				elapsedNanoseconds,
				bytesIn,
				bytesOut);
		}

		internal void RecordCallSuccess(
			MetricsOperation operation,
			long startTimestamp)
		{
			LatencyType type = operation switch
			{
				MetricsOperation.Read => LatencyType.READ,
				MetricsOperation.Write => LatencyType.WRITE,
				MetricsOperation.Batch => LatencyType.BATCH,
				MetricsOperation.Query => LatencyType.QUERY,
				_ => LatencyType.NONE
			};

			if (type == LatencyType.NONE)
			{
				return;
			}

			if (!Frozen)
			{
				callLatency[(int)type].AddNanoseconds(
					Clock.GetElapsedNanoseconds(startTimestamp));
			}
		}

		internal void RecordAttemptFailure(
			Node node,
			string ns,
			IReadOnlyList<string> namespaces,
			MetricsFailure failure,
			bool clientTimeout)
		{
			if (Frozen)
			{
				return;
			}

			if (failure == MetricsFailure.Timeout)
			{
				AddTimeoutAdmitted(clientTimeout);
			}

			if (namespaces == null)
			{
				if (ns != null)
				{
					RecordNamespaceFailure(node, ns, failure, clientTimeout);
				}
				return;
			}

			foreach (string value in namespaces)
			{
				RecordNamespaceFailure(node, value, failure, clientTimeout);
			}
		}

		private void RecordNamespaceFailure(
			Node node,
			string ns,
			MetricsFailure failure,
			bool clientTimeout)
		{
			if (failure == MetricsFailure.Timeout)
			{
				ResolveNode(node)?.AddTimeoutSplit(ns, clientTimeout);
			}
			AddCapturedFailureAdmitted(node, ns, failure);
		}

		internal void RecordBatchRecordFailure(
			Node node,
			string ns,
			MetricsFailure failure)
		{
			if (Frozen)
			{
				return;
			}

			if (failure == MetricsFailure.Timeout)
			{
				AddTimeoutAdmitted(false);
				ResolveNode(node)?.AddTimeoutSplit(ns, false);
			}
			AddCapturedFailureAdmitted(node, ns, failure);
		}

		internal void AddBatchPartialFailure()
		{
			if (!Frozen)
			{
				Interlocked.Increment(ref batchPartialFailures);
			}
		}

		internal void AddBytes(Node node, string ns, long bytesIn, long bytesOut)
		{
			if (!Frozen)
			{
				AddBytesAdmitted(node, ns, bytesIn, bytesOut);
			}
		}

		internal void AddBytesAdmitted(
			Node node,
			string ns,
			long bytesIn,
			long bytesOut)
		{
			MetricsSettings current = config;

			if (current.OperationalEnabled)
			{
				AddCapturedBytesAdmitted(node, ns, bytesIn, bytesOut);
			}
		}

		internal void AddCapturedBytesAdmitted(
			Node node,
			string ns,
			long bytesIn,
			long bytesOut)
		{
			ResolveNode(node)?.AddBytes(ns, bytesIn, bytesOut);
		}

		internal void AddLatency(
			Node node,
			string ns,
			LatencyType type,
			long elapsedNanoseconds)
		{
			if (!Frozen)
			{
				AddLatencyAdmitted(node, ns, type, elapsedNanoseconds);
			}
		}

		internal void AddLatencyAdmitted(
			Node node,
			string ns,
			LatencyType type,
			long elapsedNanoseconds)
		{
			MetricsSettings current = config;

			if (current.OperationalEnabled)
			{
				AddCapturedLatencyAdmitted(node, ns, type, elapsedNanoseconds);
			}
		}

		internal void AddCapturedLatencyAdmitted(
			Node node,
			string ns,
			LatencyType type,
			long elapsedNanoseconds)
		{
			ResolveNode(node)?.AddLatencyNanoseconds(
				ns,
				type,
				elapsedNanoseconds);
		}

		internal void AddFailure(Node node, string ns, MetricsFailure failure)
		{
			if (!Frozen)
			{
				AddFailureAdmitted(node, ns, failure);
			}
		}

		internal void AddFailureAdmitted(
			Node node,
			string ns,
			MetricsFailure failure)
		{
			MetricsSettings current = config;

			if (current.OperationalEnabled)
			{
				AddCapturedFailureAdmitted(node, ns, failure);
			}
		}

		internal void AddCapturedFailureAdmitted(
			Node node,
			string ns,
			MetricsFailure failure)
		{
			ResolveNode(node)?.AddFailure(ns, failure);
		}

		/// <summary>
		/// Copy the live entries and the pending departed entries under one lock. A node name
		/// moves from the live map to the departed map under the same lock, so a name is in
		/// one of them.
		/// </summary>
		internal MetricsDepartureCapture CaptureNodes(
			out Dictionary<string, NodeMetrics> live)
		{
			lock (createLock)
			{
				live = new Dictionary<string, NodeMetrics>(nodes, StringComparer.Ordinal);
				return CaptureDepartures();
			}
		}

		/// <summary>
		/// Read the cluster counters. <paramref name="settings"/> decides the histogram shape
		/// and which counters are on. A counter that operational metrics switch reads zero
		/// when they are off. The gauges come from the caller.
		/// </summary>
		internal ClusterMetricsSnapshot ReadCluster(
			MetricsSettings settings,
			int connectionsInUse,
			int connectionsInPool,
			int activeNodes,
			int recoverQueueSize,
			double cpuPercent,
			long memoryBytes)
		{
			bool operational = settings.OperationalEnabled;
			MetricsHistogramShape shape = settings.Shape;
			LatencyBuckets[] latency = callLatency;

			return new ClusterMetricsSnapshot(
				connectionsInUse,
				connectionsInPool,
				activeNodes,
				recoverQueueSize,
				Volatile.Read(ref connectionsOpened),
				Volatile.Read(ref connectionsClosed),
				Volatile.Read(ref invalidNodes),
				operational ? Volatile.Read(ref commandCount) : 0,
				operational ? Volatile.Read(ref commandRetries) : 0,
				operational ? Volatile.Read(ref clientTimeouts) : 0,
				operational ? Volatile.Read(ref serverTimeouts) : 0,
				operational ? Volatile.Read(ref batchPartialFailures) : 0,
				operational
					? new ClusterLatencyMetricsSnapshot(
						ReadLatency(latency[(int)LatencyType.READ], shape),
						ReadLatency(latency[(int)LatencyType.WRITE], shape),
						ReadLatency(latency[(int)LatencyType.BATCH], shape),
						ReadLatency(latency[(int)LatencyType.QUERY], shape))
					: null,
				operational
					? new ValidationMetricsSnapshot(
						Volatile.Read(ref connectionOpenFailures),
						Volatile.Read(ref connectionTlsFailures),
						Volatile.Read(ref connectionAuthFailures))
					: null,
				operational ? Volatile.Read(ref recoverEnqueued) : 0,
				operational ? Volatile.Read(ref recoverCompleted) : 0,
				operational ? Volatile.Read(ref recoverAborted) : 0,
				operational ? Volatile.Read(ref timeoutImmediate) : 0,
				operational ? Volatile.Read(ref queryRecordsQueued) : 0,
				operational ? Volatile.Read(ref queryServersConcurrent) : 0,
				operational ? Volatile.Read(ref queryAbandoned) : 0,
				operational ? cpuPercent : 0,
				operational ? memoryBytes : 0,
				operational ? ReadLatency(tendDuration, shape).Buckets : null);
		}

		internal UsageMetricsSnapshot ReadUsage(MetricsSettings settings)
		{
			return settings.UsageEnabled
				? new UsageMetricsSnapshot(
					Volatile.Read(ref apiBlocking),
					Volatile.Read(ref apiDeferred),
					Volatile.Read(ref apiBackground))
				: UsageMetricsSnapshot.Empty;
		}

		/// <summary>
		/// Read a histogram without reshaping it. A histogram of another shape than
		/// <paramref name="expected"/> reads as empty buckets of the expected shape, which is what
		/// the shape change leaves after it completes.
		/// </summary>
		private static LatencyHistogramSnapshot ReadLatency(
			LatencyBuckets buckets,
			MetricsHistogramShape expected)
		{
			return buckets.Matches(expected)
				? buckets.Read()
				: new LatencyHistogramSnapshot(new long[expected.Columns]);
		}
	}

	/// <summary>
	/// The immutable settings of a metrics session: sampling, histogram shape, and the labels
	/// and application id that a snapshot reports. The store swaps the whole object, so a reader
	/// sees one consistent set.
	/// </summary>
	internal sealed class MetricsSettings
	{
		internal readonly long PolicyGeneration;
		internal readonly bool OperationalEnabled;
		internal readonly bool UsageEnabled;
		internal readonly ulong SampleRange;
		internal readonly ulong SampleThreshold;
		internal readonly MetricsHistogramShape Shape;
		internal readonly IReadOnlyDictionary<string, string> Labels;

		/// <summary>
		/// The snapshot application id. Null until a cluster publishes the settings.
		/// </summary>
		internal readonly string AppId;

		/// <summary>
		/// The application id of the learn-metrics file, empty when none is set.
		/// </summary>
		internal readonly string FileAppId;

		internal MetricsSettings(
			MetricsPolicy policy,
			long policyGeneration = 1,
			MetricsHistogramShape previousShape = null,
			string fileAppId = null)
		{
			policy.Validate();

			PolicyGeneration = policyGeneration;
			OperationalEnabled = policy.OperationalEnabled;
			UsageEnabled = policy.UsageEnabled;
			SampleRange = policy.Sampler.Range;
			SampleThreshold = policy.Sampler.Threshold;
			Shape = previousShape?.Matches(policy) == true
				? previousShape
				: new MetricsHistogramShape(
					policy.LatencyUnit,
					policy.LatencyColumns,
					policy.LatencyShift);
			Labels = new ReadOnlyDictionary<string, string>(
				policy.labels == null
					? new Dictionary<string, string>()
					: new Dictionary<string, string>(policy.labels));

			if (fileAppId != null)
			{
				FileAppId = fileAppId;
				AppId = fileAppId.Length == 0 ? "not-set" : fileAppId;
			}
			else
			{
				FileAppId = string.Empty;
			}
		}
	}

	/// <summary>
	/// A node that left the cluster: its final counters and the runtime values of the node.
	/// </summary>
	internal sealed class DepartedEntry
	{
		internal readonly string Name;
		internal NodeMetrics Final;
		internal NodeMetricsSnapshot Runtime;
		internal long Revision;
		internal bool Pending;

		internal DepartedEntry(string name)
		{
			Name = name;
		}
	}

	/// <summary>
	/// The departed entries that are not yet exported. The revisions let an acknowledgement
	/// skip an entry that was retired again after the capture.
	/// </summary>
	internal sealed class MetricsDepartureCapture
	{
		internal static readonly MetricsDepartureCapture Empty = new(
			null,
			Array.Empty<DepartedEntry>(),
			Array.Empty<(string Name, long Revision)>(),
			0);

		internal readonly MetricsStore Store;
		internal readonly IReadOnlyList<DepartedEntry> Nodes;
		internal readonly IReadOnlyList<(string Name, long Revision)> Revisions;
		internal readonly long TruncationGeneration;

		internal MetricsDepartureCapture(
			MetricsStore store,
			IReadOnlyList<DepartedEntry> nodes,
			IReadOnlyList<(string Name, long Revision)> revisions,
			long truncationGeneration)
		{
			Store = store;
			Nodes = nodes;
			Revisions = revisions;
			TruncationGeneration = truncationGeneration;
		}

		internal bool PossiblyTruncated => TruncationGeneration != 0;
	}
}
