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
using System.Diagnostics;

namespace Aerospike.Client
{
	internal sealed partial class MetricsStore
	{
		private const int MaximumDepartureNames = 256;

		internal sealed class HistogramState
		{
			internal readonly MetricsHistogramShape Shape;
			internal readonly MetricsHistogram Histogram;

			internal HistogramState(MetricsHistogramShape shape)
			{
				Shape = shape;
				Histogram = new MetricsHistogram(shape);
			}

			internal HistogramState(
				MetricsHistogramShape shape,
				MetricsHistogram histogram)
			{
				Shape = shape;
				Histogram = histogram;
			}
		}

		private sealed class DepartureEntry
		{
			internal readonly string Name;
			internal readonly MetricsNodeNameState State;
			internal string Address;
			internal int Port;
			internal int ErrorRate;
			internal long Generation;
			internal MetricsNodeView Acknowledged;
			internal MetricsNodeFile File;

			internal DepartureEntry(
				string name,
				MetricsNodeNameState state)
			{
				Name = name;
				State = state;
			}
		}

		private readonly ConcurrentDictionary<Node, MetricsNodeGeneration> nodes =
			new(ReferenceEqualityComparer.Instance);
		private readonly ConcurrentDictionary<string, MetricsNodeNameState> nodeNames =
			new(StringComparer.Ordinal);
		private readonly object departureLock = new();
		private readonly Dictionary<string, DepartureEntry> departures =
			new(StringComparer.Ordinal);
		private long departureGeneration;
		private long departureTruncationGeneration;
		private MetricsNodeCollector removedNodeCollector;
		private MetricsNamespaceCollector callCollector;
		private volatile MetricsRuntimeConfig config;
		private readonly IMetricsRandom random;
		private readonly object processLock = new();
		private readonly object tendLock = new();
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
		private volatile HistogramState tendDuration;

		/// <summary>
		/// A frozen store ignores every write and every new call. A call or attempt that holds a
		/// frozen store can complete without effect, so no registry of open calls exists.
		/// </summary>
		internal bool Frozen => frozen;
		internal bool OperationalEnabled => !frozen && config.OperationalEnabled;

		internal MetricsRuntimeConfig RuntimeConfig => config;

		internal MetricsStore(
			MetricsPolicy policy,
			IMetricsClock clock = null,
			IMetricsRandom random = null,
			bool active = true)
		{
			StartedAt = DateTimeOffset.UtcNow;
			config = new MetricsRuntimeConfig(policy);
			removedNodeCollector = new MetricsNodeCollector(config);
			callCollector = new MetricsNamespaceCollector(config.Shape);
			Clock = clock ?? SystemMetricsClock.Instance;
			this.random = random ?? ThreadMetricsRandom.Instance;
			tendDuration = new HistogramState(config.Shape);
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
		internal MetricsRuntimeConfig ApplyPolicy(MetricsPolicy policy)
		{
			return Reshape(CreateConfig(policy));
		}

		/// <summary>
		/// Build the configuration of a policy change. It changes nothing in the store.
		/// </summary>
		internal MetricsRuntimeConfig CreateConfig(MetricsPolicy policy)
		{
			MetricsRuntimeConfig current = config;
			return new MetricsRuntimeConfig(
				policy,
				current.PolicyGeneration + 1,
				current.Shape);
		}

		internal MetricsRuntimeConfig Reshape(MetricsRuntimeConfig replacement)
		{
			lock (createLock)
			{
				MetricsHistogramShape shape = replacement.Shape;

				if (!ReferenceEquals(config.Shape, shape))
				{
					callCollector.EnsureShape(shape);
					removedNodeCollector.EnsureShape(shape);

					foreach (MetricsNodeGeneration generation in nodes.Values)
					{
						generation.Collector.EnsureShape(shape);
					}

					lock (tendLock)
					{
						if (tendDuration.Shape.ShouldReplaceWith(shape))
						{
							tendDuration = new HistogramState(shape);
						}
					}
				}
				config = replacement;
				return replacement;
			}
		}

		private bool Sample(MetricsRuntimeConfig current)
		{
			if (current.SampleThreshold == 0)
			{
				return false;
			}
			return current.SampleThreshold == current.SampleRange ||
				(random.NextUInt64() % current.SampleRange) < current.SampleThreshold;
		}
	}
}
