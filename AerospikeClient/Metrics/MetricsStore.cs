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
using System.Diagnostics;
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
		private readonly object processLock = new();
		private DateTime processTimestamp;
		private TimeSpan processCpu;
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
			using Process process = Process.GetCurrentProcess();
			processTimestamp = DateTime.UtcNow;
			processCpu = process.TotalProcessorTime;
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
			MetricsNodeView view = detached.Read(string.Empty);
			Interlocked.Add(ref connectionOpenFailures, view.OpenFailures);
			Interlocked.Add(ref connectionTlsFailures, view.TlsHandshakeFailures);
			Interlocked.Add(ref connectionAuthFailures, view.AuthFailures);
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
		/// the map needs the space.
		/// </summary>
		internal void RetireNode(
			string name,
			string address,
			int port,
			int errorRate,
			MetricsNodeFile file)
		{
			name ??= string.Empty;

			lock (createLock)
			{
				if (!nodes.TryGetValue(name, out NodeMetrics entry))
				{
					return;
				}

				MetricsSettings current = config;
				NodeMetrics final = entry.RetireAndCopy(name, current.Shape);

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
						Address = address ?? string.Empty,
						Port = port,
						ErrorRate = errorRate,
						File = file,
						Revision = ++departureRevision,
						Pending = true
					};
				}
			}
		}

		internal MetricsDepartureCapture CaptureDepartures(MetricsSettings expected)
		{
			if (expected == null)
			{
				return MetricsDepartureCapture.Empty;
			}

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
						Address = entry.Address,
						Port = entry.Port,
						ErrorRate = entry.ErrorRate,
						File = entry.File,
						Revision = entry.Revision,
						Pending = true,
						View = entry.Final.Read(entry.Name, expected.Shape)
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

		internal void AddRecoverEnqueued()
		{
			if (!Frozen && config.OperationalEnabled)
			{
				Interlocked.Increment(ref recoverEnqueued);
			}
		}

		// A recovery that was enqueued ends even after operational metrics are switched off,
		// so the end counters do not check the operational flag.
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
			AddUsageAdmitted(mode, current);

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

		internal MetricsStoreSnapshot Read(MetricsSettings expected = null)
		{
			while (true)
			{
				MetricsSettings current = expected ?? config;

				if (!ReferenceEquals(config, current))
				{
					if (expected != null)
					{
						return null;
					}
					continue;
				}
				Dictionary<string, MetricsNodeView> nodeViews = new();
				Dictionary<string, MetricsNodeView> fileViews = new();
				MetricsDepartureCapture departureCapture;

				// Retire moves a name from the live map to the departed map under this lock,
				// so a read sees the name in one place.
				lock (createLock)
				{
					foreach (KeyValuePair<string, NodeMetrics> entry in nodes)
					{
						MetricsNodeView nodeView =
							entry.Value.Read(entry.Key, current.Shape);
						fileViews[entry.Key] = nodeView;

						if (!NodeMetrics.IsZero(nodeView))
						{
							nodeViews[entry.Key] = nodeView;
						}
					}
					departureCapture = CaptureDepartures(current);
				}

				IReadOnlyList<long> tendBuckets =
					Array.AsReadOnly(CopyBuckets(tendDuration, current.Shape));
				if (!ReferenceEquals(config, current))
				{
					if (expected != null)
					{
						return null;
					}
					continue;
				}

				return new MetricsStoreSnapshot(
				StartedAt,
				current.PolicyGeneration,
				!Frozen,
				current.OperationalEnabled,
				current.UsageEnabled,
				current.Shape.Unit,
				current.Shape.Columns,
				current.Shape.Shift,
				current.SampleRange,
				current.SampleThreshold,
				Volatile.Read(ref commandCount),
				Volatile.Read(ref commandRetries),
				Volatile.Read(ref delayQueueTimeouts),
				Volatile.Read(ref clientTimeouts),
				Volatile.Read(ref serverTimeouts),
				Volatile.Read(ref batchPartialFailures),
				Volatile.Read(ref invalidNodes),
				Volatile.Read(ref connectionOpenFailures),
				Volatile.Read(ref connectionTlsFailures),
				Volatile.Read(ref connectionAuthFailures),
				Volatile.Read(ref connectionsOpened),
				Volatile.Read(ref connectionsClosed),
				Volatile.Read(ref recoverEnqueued),
				Volatile.Read(ref recoverCompleted),
				Volatile.Read(ref recoverAborted),
				Volatile.Read(ref timeoutImmediate),
				Volatile.Read(ref queryRecordsQueued),
				Volatile.Read(ref queryServersConcurrent),
				Volatile.Read(ref queryAbandoned),
				tendBuckets,
				Volatile.Read(ref apiBlocking),
				Volatile.Read(ref apiDeferred),
				Volatile.Read(ref apiBackground),
				new ReadOnlyDictionary<string, MetricsNodeView>(nodeViews))
				{
					Config = current,
					CallLatency = CopyCallLatency(current.Shape),
					FileNodeViews =
						new ReadOnlyDictionary<string, MetricsNodeView>(
							fileViews),
					Departures = departureCapture
				};
			}
		}

		/// <summary>
		/// Copy a histogram without reshaping it. A histogram of another shape than
		/// <paramref name="expected"/> reads as empty buckets of the expected shape, which is what
		/// the shape change leaves after it completes.
		/// </summary>
		private static long[] CopyBuckets(
			LatencyBuckets buckets,
			MetricsHistogramShape expected)
		{
			return buckets.Matches(expected)
				? buckets.CopyBuckets()
				: new long[expected.Columns];
		}

		private IReadOnlyDictionary<LatencyType, IReadOnlyList<long>> CopyCallLatency(
			MetricsHistogramShape expected)
		{
			LatencyBuckets[] current = callLatency;
			Dictionary<LatencyType, IReadOnlyList<long>> latency = new(current.Length);

			for (int i = 0; i < current.Length; i++)
			{
				latency[(LatencyType)i] =
					Array.AsReadOnly(CopyBuckets(current[i], expected));
			}
			return new ReadOnlyDictionary<LatencyType, IReadOnlyList<long>>(latency);
		}

		internal void ReadProcess(out double cpuPercent, out long memoryBytes)
		{
			lock (processLock)
			{
				using Process process = Process.GetCurrentProcess();
				DateTime timestamp = DateTime.UtcNow;
				TimeSpan cpu = process.TotalProcessorTime;
				double elapsedMs = (timestamp - processTimestamp).TotalMilliseconds;

				cpuPercent = elapsedMs <= 0
					? 0
					: (cpu - processCpu).TotalMilliseconds /
						(Environment.ProcessorCount * elapsedMs) * 100;
				memoryBytes = process.WorkingSet64;
				processTimestamp = timestamp;
				processCpu = cpu;
			}
		}
	}

	internal sealed record MetricsNamespaceView(
		string Namespace,
		long Errors,
		long Timeouts,
		long ClientTimeouts,
		long ServerTimeouts,
		long KeyBusy,
		long RecordTooBig,
		long DeviceOverload,
		long BytesIn,
		long BytesOut,
		IReadOnlyDictionary<LatencyType, IReadOnlyList<long>> Latency);

	internal sealed record MetricsNodeView(
		string Name,
		long Opened,
		long Closed,
		long PoolExhausted,
		long OpenFailures,
		long TlsHandshakeFailures,
		long AuthFailures,
		IReadOnlyList<long> ConnectionLatency,
		IReadOnlyDictionary<string, MetricsNamespaceView> Namespaces);

	internal sealed record MetricsStoreSnapshot(
		DateTimeOffset StartedAt,
		long ConfigGeneration,
		bool Active,
		bool OperationalEnabled,
		bool UsageEnabled,
		MetricsLatencyUnit LatencyUnit,
		int LatencyColumns,
		int LatencyShift,
		ulong SampleRange,
		ulong SampleThreshold,
		long CommandCount,
		long CommandRetries,
		long DelayQueueTimeouts,
		long ClientTimeouts,
		long ServerTimeouts,
		long BatchPartialFailures,
		long InvalidNodes,
		long ConnectionOpenFailures,
		long ConnectionTlsFailures,
		long ConnectionAuthFailures,
		long ConnectionsOpened,
		long ConnectionsClosed,
		long RecoverEnqueued,
		long RecoverCompleted,
		long RecoverAborted,
		long TimeoutImmediate,
		long QueryRecordsQueued,
		long QueryServersConcurrent,
		long QueryAbandoned,
		IReadOnlyList<long> TendDuration,
		long ApiBlocking,
		long ApiDeferred,
		long ApiBackground,
		IReadOnlyDictionary<string, MetricsNodeView> Nodes)
	{
		internal MetricsRuntimeView Runtime { get; init; }
		internal MetricsSettings Config { get; init; }
		/// <summary>
		/// The view of every node name, active or not, for the lines of the learn-metrics file.
		/// </summary>
		internal IReadOnlyDictionary<string, MetricsNodeView>
			FileNodeViews { get; init; }
		internal MetricsDepartureCapture Departures { get; init; }
		internal IReadOnlyDictionary<LatencyType, IReadOnlyList<long>>
			CallLatency { get; init; }
	}

	internal sealed record MetricsRuntimeNodeView(
		string Name,
		string Address,
		int Port,
		int ConnectionsInPool,
		int ConnectionsInUse,
		int ErrorRate,
		ConnectionStats SyncConnections,
		ConnectionStats AsyncConnections,
		bool Active,
		MetricsNodeFile File);

	internal sealed record MetricsRuntimeView(
		DateTime Timestamp,
		string ClientType,
		string ClientVersion,
		string ClusterName,
		string AppId,
		string FileAppId,
		IReadOnlyDictionary<string, string> Labels,
		double CpuPercent,
		long MemoryBytes,
		long FileMemoryBytes,
		int ActiveNodes,
		int InvalidNodes,
		int RecoverQueueSize,
		int ConnectionsInPool,
		int ConnectionsInUse,
		int AsyncThreadsInUse,
		int AsyncCompletionPortsInUse,
		IReadOnlyList<MetricsRuntimeNodeView> Nodes,
		IReadOnlyList<MetricsRuntimeNodeView> FileNodes);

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
	/// A node that left the cluster: its final counters and file fields. A copy taken by a
	/// capture also holds the read view.
	/// </summary>
	internal sealed class DepartedEntry
	{
		internal readonly string Name;
		internal NodeMetrics Final;
		internal string Address;
		internal int Port;
		internal int ErrorRate;
		internal long Revision;
		internal bool Pending;
		internal MetricsNodeFile File;
		internal MetricsNodeView View;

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
