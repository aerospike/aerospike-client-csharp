/* 
 * Copyright 2012-2025 Aerospike, Inc.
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

using static Aerospike.Client.Latency;

namespace Aerospike.Client
{
	/// <summary>
	/// Client metrics listener.
	/// </summary>
	public sealed class NodeMetrics : IDisposable
	{
		private sealed class NamespaceFailures
		{
			internal long Errors;
			internal long Timeouts;
			internal long ClientTimeouts;
			internal long ServerTimeouts;
			internal long KeyBusy;
			internal long RecordTooBig;
			internal long DeviceOverload;

			internal bool HasCount =>
				Errors != 0 ||
				Timeouts != 0 ||
				ClientTimeouts != 0 ||
				ServerTimeouts != 0 ||
				KeyBusy != 0 ||
				RecordTooBig != 0 ||
				DeviceOverload != 0;
		}

		public Histograms Histograms { get; private set; }
		public Counter BytesInCounter;
		public Counter BytesOutCounter;
		private readonly object operationalLock = new();
		private readonly Dictionary<string, NamespaceFailures> failures =
			new(StringComparer.Ordinal);
		private long opened;
		private long closed;
		private long poolExhausted;
		private long openFailures;
		private long tlsHandshakeFailures;
		private long authFailures;
		private long bytesInTotal;
		private long bytesOutTotal;
		private bool retired;
		private int disposed;

		/// <summary>
		/// Initialize extended node metrics.
		/// </summary>
		public NodeMetrics(MetricsPolicy policy)
		{
			int latencyColumns = policy.LatencyColumns;
			int latencyShift = policy.LatencyShift;
			this.BytesInCounter = new Counter();
			this.BytesOutCounter = new Counter();

			Histograms = new Histograms(
				latencyColumns,
				latencyShift,
				policy.LatencyUnit);
		}

		internal NodeMetrics(
			MetricsStore store,
			MetricsHistogramShape shape,
			bool detached = false)
		{
			Store = store;
			Detached = detached;
			BytesInCounter = new Counter();
			BytesOutCounter = new Counter();
			Histograms = new Histograms(
				shape.Columns,
				shape.Shift,
				shape.Unit);
		}

		/// <summary>
		/// The store that owns this object. Null for an object that a caller created.
		/// </summary>
		internal MetricsStore Store { get; }

		/// <summary>
		/// True for the private object of a node that is not yet admitted to the cluster.
		/// </summary>
		internal bool Detached { get; }

		internal bool Retired
		{
			get
			{
				lock (operationalLock)
				{
					return retired;
				}
			}
		}

		internal long OpenedCount
		{
			get
			{
				lock (operationalLock)
				{
					return opened;
				}
			}
		}

		internal long ClosedCount
		{
			get
			{
				lock (operationalLock)
				{
					return closed;
				}
			}
		}

		/// <summary>
		/// The bytes received by the node. A batch that spans several namespaces adds its bytes
		/// to each namespace counter, so the sum of <see cref="BytesInCounter"/> can be higher.
		/// This total counts every byte once.
		/// </summary>
		internal long BytesInTotal
		{
			get
			{
				lock (operationalLock)
				{
					return BytesInCounter == null ? 0 : bytesInTotal;
				}
			}
		}

		/// <summary>
		/// The bytes sent by the node. See <see cref="BytesInTotal"/>.
		/// </summary>
		internal long BytesOutTotal
		{
			get
			{
				lock (operationalLock)
				{
					return BytesOutCounter == null ? 0 : bytesOutTotal;
				}
			}
		}

		/// <summary>
		/// Add elapsed time in milliseconds to latency buckets corresponding to latency type.
		/// </summary>
		/// <param name="ns">namespace</param>
		/// <param name="type"></param>
		/// <param name="elapsedMs">elapsed time, in milliseconds</param>
		public void AddLatency(string ns, LatencyType type, double elapsedMs)
		{
			lock (operationalLock)
			{
				if (!retired)
				{
					Histograms?.AddLatency(ns, type, elapsedMs);
				}
			}
		}

		internal void AddLatencyNanoseconds(
			string ns,
			LatencyType type,
			long elapsedNanoseconds)
		{
			lock (operationalLock)
			{
				if (!retired && type != LatencyType.NONE)
				{
					Histograms?.AddLatencyNanoseconds(
						ns,
						type,
						elapsedNanoseconds);
				}
			}
		}

		internal void AddBytes(string ns, long bytesIn, long bytesOut)
		{
			lock (operationalLock)
			{
				if (!retired)
				{
					bytesInTotal += bytesIn;
					bytesOutTotal += bytesOut;
					BytesInCounter?.Increment(ns, bytesIn);
					BytesOutCounter?.Increment(ns, bytesOut);
				}
			}
		}

		internal void AddBytesIn(string ns, long count)
		{
			lock (operationalLock)
			{
				if (!retired)
				{
					bytesInTotal += count;
					BytesInCounter?.Increment(ns, count);
				}
			}
		}

		internal void AddBytesOut(string ns, long count)
		{
			lock (operationalLock)
			{
				if (!retired)
				{
					bytesOutTotal += count;
					BytesOutCounter?.Increment(ns, count);
				}
			}
		}

		internal void AddOpened()
		{
			lock (operationalLock)
			{
				if (!retired)
				{
					opened++;
				}
			}
		}

		internal void AddClosed()
		{
			lock (operationalLock)
			{
				if (!retired)
				{
					closed++;
				}
			}
		}

		internal void AddPoolExhausted()
		{
			lock (operationalLock)
			{
				if (!retired)
				{
					poolExhausted++;
				}
			}
		}

		internal void AddConnectionFailure(
			ConnectionFailurePhase phase,
			bool opening)
		{
			lock (operationalLock)
			{
				if (retired)
				{
					return;
				}

				if (opening)
				{
					openFailures++;
				}

				if (phase == ConnectionFailurePhase.Tls)
				{
					tlsHandshakeFailures++;
				}
				else if (phase == ConnectionFailurePhase.Auth)
				{
					authFailures++;
				}
			}
		}

		internal void AddConnectionLatency(long elapsedNanoseconds)
		{
			AddLatencyNanoseconds(string.Empty, LatencyType.CONN, elapsedNanoseconds);
		}

		internal void AddFailure(string ns, MetricsFailure failure)
		{
			if (failure == MetricsFailure.None)
			{
				return;
			}

			lock (operationalLock)
			{
				if (retired)
				{
					return;
				}
				NamespaceFailures counts = GetFailures(ns);

				switch (failure)
				{
					case MetricsFailure.Timeout:
						counts.Timeouts++;
						break;

					case MetricsFailure.KeyBusy:
						counts.KeyBusy++;
						break;

					case MetricsFailure.RecordTooBig:
						counts.RecordTooBig++;
						break;

					case MetricsFailure.DeviceOverload:
						counts.DeviceOverload++;
						break;

					case MetricsFailure.Error:
						counts.Errors++;
						break;
				}
			}
		}

		internal void AddTimeoutSplit(string ns, bool client)
		{
			lock (operationalLock)
			{
				if (retired)
				{
					return;
				}
				NamespaceFailures counts = GetFailures(ns);

				if (client)
				{
					counts.ClientTimeouts++;
				}
				else
				{
					counts.ServerTimeouts++;
				}
			}
		}

		private NamespaceFailures GetFailures(string ns)
		{
			ns ??= string.Empty;

			if (!failures.TryGetValue(ns, out NamespaceFailures counts))
			{
				counts = new NamespaceFailures();
				failures.Add(ns, counts);
			}
			return counts;
		}

		/// <summary>
		/// Add the counters and the histograms of another object. When the histogram shape of
		/// the source is not the shape of this object, only the scalars are added.
		/// </summary>
		internal void AddFrom(NodeMetrics source)
		{
			lock (source.operationalLock)
			{
				lock (operationalLock)
				{
					if (retired)
					{
						return;
					}
					opened += source.opened;
					closed += source.closed;
					poolExhausted += source.poolExhausted;
					openFailures += source.openFailures;
					tlsHandshakeFailures += source.tlsHandshakeFailures;
					authFailures += source.authFailures;
					bytesInTotal += source.bytesInTotal;
					bytesOutTotal += source.bytesOutTotal;
					Histograms sourceHistograms = source.Histograms;
					bool histogramsMatch = sourceHistograms != null &&
						Histograms?.Matches(sourceHistograms.GetShape()) == true;
					LatencyBuckets connection = histogramsMatch
						? sourceHistograms.GetShape().CreateBuckets()
						: null;

					foreach (string ns in source.GetNamespaceNames())
					{
						long bytesIn = source.BytesInCounter?.GetCountByNS(ns) ?? 0;
						long bytesOut = source.BytesOutCounter?.GetCountByNS(ns) ?? 0;

						if (bytesIn != 0 || bytesOut != 0)
						{
							BytesInCounter?.Increment(ns, bytesIn);
							BytesOutCounter?.Increment(ns, bytesOut);
						}

						if (source.failures.TryGetValue(ns, out NamespaceFailures from) &&
							from.HasCount)
						{
							NamespaceFailures counts = GetFailures(ns);
							counts.Errors += from.Errors;
							counts.Timeouts += from.Timeouts;
							counts.ClientTimeouts += from.ClientTimeouts;
							counts.ServerTimeouts += from.ServerTimeouts;
							counts.KeyBusy += from.KeyBusy;
							counts.RecordTooBig += from.RecordTooBig;
							counts.DeviceOverload += from.DeviceOverload;
						}

						if (histogramsMatch && sourceHistograms.histoMap.ContainsKey(ns))
						{
							LatencyBuckets[] buckets = sourceHistograms.GetBuckets(ns);

							for (int i = 0; i < buckets.Length; i++)
							{
								if (i == (int)LatencyType.CONN)
								{
									connection.AddFrom(buckets[i]);
								}
								else if (buckets[i].HasSamples)
								{
									Histograms.GetOrCreateBuckets(ns)[i].AddFrom(buckets[i]);
								}
							}
						}
					}

					// The connection latency of every namespace moves to the empty-name row.
					if (connection?.HasSamples == true)
					{
						Histograms.GetOrCreateBuckets(string.Empty)[(int)LatencyType.CONN]
							.AddFrom(connection);
					}
				}
			}
		}

		/// <summary>
		/// Every namespace that has a byte count, a failure count or a histogram. The caller
		/// holds the lock.
		/// </summary>
		private HashSet<string> GetNamespaceNames()
		{
			HashSet<string> names = new(failures.Keys, StringComparer.Ordinal);

			if (BytesInCounter != null)
			{
				names.UnionWith(BytesInCounter.GetNamespaces());
			}

			if (BytesOutCounter != null)
			{
				names.UnionWith(BytesOutCounter.GetNamespaces());
			}

			if (Histograms != null)
			{
				names.UnionWith(Histograms.GetNamespaces());
			}
			return names;
		}

		/// <summary>
		/// Stop accepting writes and return a copy of the final values. A write that arrives
		/// later through a reference to this object is ignored. Returns null if the object
		/// was already retired.
		/// </summary>
		internal NodeMetrics RetireAndCopy(MetricsHistogramShape shape)
		{
			lock (operationalLock)
			{
				if (retired)
				{
					return null;
				}
				retired = true;

				NodeMetrics copy = new(Store, Histograms?.GetShape() ?? shape);
				copy.AddFrom(this);
				return copy;
			}
		}

		internal void Reshape(MetricsPolicy policy)
		{
			if (Histograms?.Matches(policy) == false)
			{
				ReplaceHistograms(CreateHistograms(policy));
			}
		}

		internal void Reshape(MetricsHistogramShape shape)
		{
			if (Histograms?.Matches(shape) == false)
			{
				ReplaceHistograms(
					new Histograms(shape.Columns, shape.Shift, shape.Unit));
			}
		}

		internal static Histograms CreateHistograms(
			MetricsPolicy policy)
		{
			return new Histograms(
				policy.LatencyColumns,
				policy.LatencyShift,
				policy.LatencyUnit);
		}

		internal Histograms ReplaceHistograms(
			Histograms replacement)
		{
			lock (operationalLock)
			{
				// Do not dispose the previous map here. A command that captured it before
				// the swap may still be recording latency. It becomes collectible when
				// those in-flight readers release it.
				Histograms previous = Histograms;
				Histograms = replacement;
				return previous;
			}
		}

		internal void RecordSuccess(
			string ns,
			IReadOnlyList<string> namespaces,
			LatencyType type,
			long elapsedNanoseconds,
			long bytesIn,
			long bytesOut)
		{
			lock (operationalLock)
			{
				if (retired)
				{
					return;
				}

				bytesInTotal += bytesIn;
				bytesOutTotal += bytesOut;

				// A sub-batch that spans several namespaces adds its full bytes to each one.
				if (namespaces != null)
				{
					foreach (string value in namespaces)
					{
						BytesInCounter?.Increment(value, bytesIn);
						BytesOutCounter?.Increment(value, bytesOut);
					}
				}
				else if (ns != null)
				{
					BytesInCounter?.Increment(ns, bytesIn);
					BytesOutCounter?.Increment(ns, bytesOut);
				}

				if (elapsedNanoseconds > 0)
				{
					if (namespaces == null)
					{
						if (ns != null)
						{
							Histograms?.AddLatencyNanoseconds(
								ns,
								type,
								elapsedNanoseconds);
						}
					}
					else
					{
						foreach (string value in namespaces)
						{
							Histograms?.AddLatencyNanoseconds(
								value,
								type,
								elapsedNanoseconds);
						}
					}
				}
			}
		}

		internal void ReadConnectionFailures(out long open, out long tls, out long auth)
		{
			lock (operationalLock)
			{
				open = openFailures;
				tls = tlsHandshakeFailures;
				auth = authFailures;
			}
		}

		/// <summary>
		/// True when nothing was recorded for the object. A histogram of another shape than
		/// <paramref name="expected"/> counts as empty, as it reads as zero buckets.
		/// </summary>
		internal bool IsEmpty(MetricsHistogramShape expected)
		{
			lock (operationalLock)
			{
				if (opened != 0 ||
					closed != 0 ||
					poolExhausted != 0 ||
					openFailures != 0 ||
					tlsHandshakeFailures != 0 ||
					authFailures != 0 ||
					failures.Values.Any(counts => counts.HasCount) ||
					HasCount(BytesInCounter) ||
					HasCount(BytesOutCounter))
				{
					return false;
				}

				if (Histograms == null || !Histograms.Matches(expected))
				{
					return true;
				}
				return !Histograms.GetNamespaces().Any(ns =>
					Histograms.GetBuckets(ns).Any(buckets => buckets.HasSamples));
			}
		}

		private static bool HasCount(Counter counter)
		{
			return counter != null &&
				counter.GetNamespaces().Any(ns => counter.GetCountByNS(ns) != 0);
		}

		/// <summary>
		/// Read the values of this object into a node snapshot. <paramref name="runtime"/> holds
		/// the values of the live node (name, address, gauges, file-only members); this method
		/// adds the counters and histograms. A histogram of another shape than
		/// <paramref name="expected"/> reads as zero buckets of the expected shape. The scalars
		/// stay.
		/// </summary>
		internal NodeMetricsSnapshot Snapshot(
			NodeMetricsSnapshot runtime,
			MetricsHistogramShape expected,
			bool operational)
		{
			lock (operationalLock)
			{
				List<NamespaceMetricsSnapshot> namespaces = new();
				LatencyBuckets connection = null;

				if (operational)
				{
					Histograms histograms = Histograms;
					bool matches = histograms?.Matches(expected) != false;
					int ownColumns = histograms?.GetShape().Columns ?? 0;
					connection = new LatencyBuckets(
						matches ? ownColumns : expected.Columns,
						expected.Shift,
						expected.Unit);
					HashSet<string> bytesNames = new(StringComparer.Ordinal);

					if (BytesInCounter != null)
					{
						bytesNames.UnionWith(BytesInCounter.GetNamespaces());
					}

					if (BytesOutCounter != null)
					{
						bytesNames.UnionWith(BytesOutCounter.GetNamespaces());
					}

					foreach (string ns in GetNamespaceNames().OrderBy(
						name => name,
						StringComparer.Ordinal))
					{
						LatencyBuckets[] buckets =
							histograms?.histoMap.ContainsKey(ns) == true
								? histograms.GetBuckets(ns)
								: null;
						LatencyHistogramSnapshot[] latency = new LatencyHistogramSnapshot[Latency.GetMax()];
						bool hasLatency = false;

						for (int i = 0; i < latency.Length; i++)
						{
							if (i == (int)LatencyType.CONN)
							{
								if (matches && buckets != null)
								{
									connection.AddFrom(buckets[i]);
								}
								continue;
							}
							LatencyHistogramSnapshot read = buckets?[i].Read();
							hasLatency |= read?.Count > 0;
							latency[i] = matches
								? read ?? new LatencyHistogramSnapshot(new long[ownColumns])
								: new LatencyHistogramSnapshot(new long[expected.Columns]);
						}
						failures.TryGetValue(ns, out NamespaceFailures counts);
						long bytesIn = BytesInCounter?.GetCountByNS(ns) ?? 0;
						long bytesOut = BytesOutCounter?.GetCountByNS(ns) ?? 0;

						if (counts != null ||
							hasLatency ||
							bytesNames.Contains(ns))
						{
							runtime.FileNamespaces.TryGetValue(ns, out MetricsNamespaceFile file);
							namespaces.Add(new NamespaceMetricsSnapshot(
								ns,
								counts?.Errors ?? 0,
								counts?.ClientTimeouts ?? 0,
								counts?.ServerTimeouts ?? 0,
								counts?.KeyBusy ?? 0,
								counts?.RecordTooBig ?? 0,
								counts?.DeviceOverload ?? 0,
								bytesIn,
								bytesOut,
								new NamespaceLatencyMetricsSnapshot(
									latency[(int)LatencyType.READ],
									latency[(int)LatencyType.WRITE],
									latency[(int)LatencyType.BATCH],
									latency[(int)LatencyType.QUERY]),
								file.Errors,
								file.Timeouts,
								file.KeyBusy));
						}
					}
				}

				return new NodeMetricsSnapshot(
					runtime.Name,
					runtime.Address,
					runtime.Port,
					runtime.ErrorRate,
					new ConnectionMetricsSnapshot(
						runtime.Connections.InUse,
						runtime.Connections.InPool,
						opened,
						closed,
						operational ? poolExhausted : 0,
						operational ? openFailures : 0,
						operational ? tlsHandshakeFailures : 0,
						operational ? authFailures : 0),
					operational ? new NodeLatencyMetricsSnapshot(connection.Read()) : null,
					namespaces,
					runtime.FileSyncConnections,
					runtime.FileAsyncConnections,
					runtime.FileNamespaces);
			}
		}

		private void Dispose(bool disposing)
		{
			if (Interlocked.Exchange(ref disposed, 1) == 0)
			{
				if (disposing)
				{
					BytesInCounter?.Dispose();
					BytesInCounter = null;
					BytesOutCounter?.Dispose();
					BytesOutCounter = null;
					Histograms?.Dispose();
					Histograms = null;
				}

			}
		}

		public void Dispose()
		{
			// Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
			Dispose(disposing: true);
			GC.SuppressFinalize(this);
		}
	}
}
