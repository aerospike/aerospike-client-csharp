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
using System.Diagnostics;
using static Aerospike.Client.Latency;

namespace Aerospike.Client
{
	internal sealed partial class MetricsStore
	{
		internal MetricsStoreSnapshot Read(MetricsRuntimeConfig expected = null)
		{
			while (true)
			{
				MetricsRuntimeConfig current = expected ?? config;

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
}
