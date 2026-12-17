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
using System.Collections.ObjectModel;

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

		internal void AddFrom(NodeMetrics source)
		{
			MetricsNodeView view;
			MetricsHistogramShape sourceShape;

			lock (source.operationalLock)
			{
				view = source.ReadUnlocked(string.Empty);
				sourceShape = source.Histograms?.GetShape();
			}
			ApplyView(view, sourceShape);
		}

		/// <summary>
		/// Add the counters and the histograms of a view. When the histogram shape of the
		/// source is not the shape of this object, only the scalars are added.
		/// </summary>
		private void ApplyView(MetricsNodeView view, MetricsHistogramShape sourceShape)
		{
			lock (operationalLock)
			{
				if (retired)
				{
					return;
				}
				opened += view.Opened;
				closed += view.Closed;
				poolExhausted += view.PoolExhausted;
				openFailures += view.OpenFailures;
				tlsHandshakeFailures += view.TlsHandshakeFailures;
				authFailures += view.AuthFailures;
				bool histogramsMatch = sourceShape != null &&
					Histograms?.Matches(sourceShape) == true;

				foreach (KeyValuePair<string, MetricsNamespaceView> entry in view.Namespaces)
				{
					MetricsNamespaceView ns = entry.Value;

					if (ns.BytesIn != 0 || ns.BytesOut != 0)
					{
						BytesInCounter?.Increment(entry.Key, ns.BytesIn);
						BytesOutCounter?.Increment(entry.Key, ns.BytesOut);
					}

					if (ns.Errors != 0 ||
						ns.Timeouts != 0 ||
						ns.ClientTimeouts != 0 ||
						ns.ServerTimeouts != 0 ||
						ns.KeyBusy != 0 ||
						ns.RecordTooBig != 0 ||
						ns.DeviceOverload != 0)
					{
						NamespaceFailures counts = GetFailures(entry.Key);
						counts.Errors += ns.Errors;
						counts.Timeouts += ns.Timeouts;
						counts.ClientTimeouts += ns.ClientTimeouts;
						counts.ServerTimeouts += ns.ServerTimeouts;
						counts.KeyBusy += ns.KeyBusy;
						counts.RecordTooBig += ns.RecordTooBig;
						counts.DeviceOverload += ns.DeviceOverload;
					}

					if (histogramsMatch)
					{
						AddBuckets(entry.Key, ns.Latency);
					}
				}

				if (histogramsMatch &&
					view.ConnectionLatency.Any(value => value != 0))
				{
					AddBuckets(
						string.Empty,
						new Dictionary<LatencyType, IReadOnlyList<long>>
						{
							[LatencyType.CONN] = view.ConnectionLatency
						});
				}
			}
		}

		private void AddBuckets(
			string ns,
			IReadOnlyDictionary<LatencyType, IReadOnlyList<long>> latency)
		{
			foreach (KeyValuePair<LatencyType, IReadOnlyList<long>> entry in latency)
			{
				if (entry.Value.All(value => value == 0))
				{
					continue;
				}
				Histograms.GetOrCreateBuckets(ns)[(int)entry.Key].AddBuckets(entry.Value);
			}
		}

		/// <summary>
		/// Stop accepting writes and return a copy of the final values. A write that arrives
		/// later through a reference to this object is ignored. Returns null if the object
		/// was already retired.
		/// </summary>
		internal NodeMetrics RetireAndCopy(string name, MetricsHistogramShape shape)
		{
			MetricsNodeView view;
			MetricsHistogramShape ownShape;

			lock (operationalLock)
			{
				if (retired)
				{
					return null;
				}
				retired = true;
				view = ReadUnlocked(name);
				ownShape = Histograms?.GetShape();
			}

			NodeMetrics copy = new(
				Store,
				ownShape ?? shape);
			copy.ApplyView(view, ownShape);
			return copy;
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
			string bytesNamespace,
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

				if (bytesNamespace != null)
				{
					BytesInCounter?.Increment(bytesNamespace, bytesIn);
					BytesOutCounter?.Increment(bytesNamespace, bytesOut);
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

		internal MetricsNodeView Read(string name)
		{
			lock (operationalLock)
			{
				return ReadUnlocked(name);
			}
		}

		private MetricsNodeView ReadUnlocked(string name)
		{
			HashSet<string> namespaceNames = new(StringComparer.Ordinal);
			Counter bytesIn = BytesInCounter;
			Counter bytesOut = BytesOutCounter;
			Histograms histograms = Histograms;
			HashSet<string> bytesInNames = bytesIn == null
				? new HashSet<string>(StringComparer.Ordinal)
				: new HashSet<string>(
					bytesIn.GetNamespaces(),
					StringComparer.Ordinal);
			HashSet<string> bytesOutNames = bytesOut == null
				? new HashSet<string>(StringComparer.Ordinal)
				: new HashSet<string>(
					bytesOut.GetNamespaces(),
					StringComparer.Ordinal);

			namespaceNames.UnionWith(bytesInNames);
			namespaceNames.UnionWith(bytesOutNames);
			namespaceNames.UnionWith(failures.Keys);
			if (histograms != null)
			{
				namespaceNames.UnionWith(histograms.GetNamespaces());
			}

			Dictionary<string, MetricsNamespaceView> namespaces =
				new(StringComparer.Ordinal);
			int columns = histograms?.GetShape().Columns ?? 0;
			long[] connectionLatency = new long[columns];

			foreach (string ns in namespaceNames)
			{
				Dictionary<LatencyType, IReadOnlyList<long>> latency = new();
				LatencyBuckets[] buckets =
					histograms?.histoMap.ContainsKey(ns) == true
						? histograms.GetBuckets(ns)
						: null;

				bool hasNamespaceLatency = false;

				for (int i = 0; i < Latency.GetMax(); i++)
				{
					long[] copy = buckets == null
						? new long[columns]
						: buckets[i].CopyBuckets();

					if ((LatencyType)i == LatencyType.CONN)
					{
						for (int bucket = 0;
							bucket < Math.Min(connectionLatency.Length, copy.Length);
							bucket++)
						{
							connectionLatency[bucket] += copy[bucket];
						}
						latency[(LatencyType)i] =
							Array.AsReadOnly(new long[columns]);
					}
					else
					{
						hasNamespaceLatency |= copy.Any(value => value != 0);
						latency[(LatencyType)i] = Array.AsReadOnly(copy);
					}
				}
				failures.TryGetValue(ns, out NamespaceFailures counts);

				if (bytesInNames.Contains(ns) ||
					bytesOutNames.Contains(ns) ||
					counts != null ||
					hasNamespaceLatency)
				{
					namespaces[ns] = new MetricsNamespaceView(
						ns,
						counts?.Errors ?? 0,
						counts?.Timeouts ?? 0,
						counts?.ClientTimeouts ?? 0,
						counts?.ServerTimeouts ?? 0,
						counts?.KeyBusy ?? 0,
						counts?.RecordTooBig ?? 0,
						counts?.DeviceOverload ?? 0,
						bytesIn?.GetCountByNS(ns) ?? 0,
						bytesOut?.GetCountByNS(ns) ?? 0,
						new ReadOnlyDictionary<
							LatencyType,
							IReadOnlyList<long>>(latency));
				}
			}

			return new MetricsNodeView(
				name,
				opened,
				closed,
				poolExhausted,
				openFailures,
				tlsHandshakeFailures,
				authFailures,
				Array.AsReadOnly(connectionLatency),
				new ReadOnlyDictionary<string, MetricsNamespaceView>(
					namespaces));
		}

		internal MetricsNodeView Read(
			string name,
			MetricsHistogramShape expected)
		{
			lock (operationalLock)
			{
				MetricsNodeView view = ReadUnlocked(name);
				return Histograms?.Matches(expected) != false
					? view
					: NormalizeShape(
						view,
						expected);
			}
		}

		/// <summary>
		/// The view of a node whose histograms have another shape than the one expected.
		/// Scalars stay. Histograms are empty buckets of the expected shape.
		/// </summary>
		internal static MetricsNodeView NormalizeShape(
			MetricsNodeView source,
			MetricsHistogramShape targetShape)
		{
			Dictionary<string, MetricsNamespaceView> namespaces =
				new(StringComparer.Ordinal);

			foreach (KeyValuePair<string, MetricsNamespaceView> entry in
				source.Namespaces)
			{
				MetricsNamespaceView ns = entry.Value;
				Dictionary<LatencyType, IReadOnlyList<long>> latency = new();

				for (int i = 0; i < Latency.GetMax(); i++)
				{
					latency[(LatencyType)i] = Array.AsReadOnly(
						new long[targetShape.Columns]);
				}

				namespaces[entry.Key] = new MetricsNamespaceView(
					ns.Namespace,
					ns.Errors,
					ns.Timeouts,
					ns.ClientTimeouts,
					ns.ServerTimeouts,
					ns.KeyBusy,
					ns.RecordTooBig,
					ns.DeviceOverload,
					ns.BytesIn,
					ns.BytesOut,
					new ReadOnlyDictionary<
						LatencyType,
						IReadOnlyList<long>>(latency));
			}

			return new MetricsNodeView(
				source.Name,
				source.Opened,
				source.Closed,
				source.PoolExhausted,
				source.OpenFailures,
				source.TlsHandshakeFailures,
				source.AuthFailures,
				Array.AsReadOnly(new long[targetShape.Columns]),
				new ReadOnlyDictionary<string, MetricsNamespaceView>(
					namespaces));
		}

		internal static bool IsZero(MetricsNodeView view)
		{
			return view.Opened == 0 &&
				view.Closed == 0 &&
				view.PoolExhausted == 0 &&
				view.OpenFailures == 0 &&
				view.TlsHandshakeFailures == 0 &&
				view.AuthFailures == 0 &&
				view.ConnectionLatency.All(value => value == 0) &&
				view.Namespaces.Values.All(ns =>
					ns.Errors == 0 &&
					ns.Timeouts == 0 &&
					ns.ClientTimeouts == 0 &&
					ns.ServerTimeouts == 0 &&
					ns.KeyBusy == 0 &&
					ns.RecordTooBig == 0 &&
					ns.DeviceOverload == 0 &&
					ns.BytesIn == 0 &&
					ns.BytesOut == 0 &&
					ns.Latency.Values.All(
						buckets => buckets.All(value => value == 0)));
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
