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

using static Aerospike.Client.Latency;

namespace Aerospike.Client
{
	internal enum MetricsFailure
	{
		None,
		Timeout,
		KeyBusy,
		RecordTooBig,
		DeviceOverload,
		Error
	}

	internal enum ApiExecutionMode
	{
		Blocking,
		Deferred,
		Background
	}

	internal enum MetricsOperation
	{
		Read,
		Write,
		Batch,
		Query,
		CountOnly,
		CountOnlyData,
		Uninstrumented
	}

	internal enum ConnectionFailurePhase
	{
		Open,
		Tls,
		Auth
	}

	/// <summary>
	/// One user call, from the API entry point to its completion. The call completes at most once: the first of
	/// <see cref="CompleteSuccess"/>, <see cref="CompleteFailure"/> and
	/// <see cref="CompleteAbandoned"/> wins, and every later one is ignored.
	/// <para>
	/// Who completes the call:
	/// </para>
	/// <list type="table">
	/// <item><term>Sync point call</term><description>The API scope (<see cref="ApiMetricsCall"/>)
	/// completes it in <see cref="EndScope"/>: success if the command called
	/// <see cref="MarkSuccessfulWork"/>, otherwise failure.</description></item>
	/// <item><term>Async call</term><description>The async command completes it in
	/// OnSuccess or OnFailure. <see cref="DeferCompletionToAsyncCommand"/> makes the scope
	/// skip completion. If scheduling is rejected, a command that owns the call completes it
	/// once as a failure and rethrows.</description></item>
	/// <item><term>Iterator (query, scan)</term><description>The executor completes it at the
	/// end of the stream, on Close, or by abandon. <see cref="DeferCompletionToIterator"/>
	/// makes the scope skip completion. Abandon counts once.</description></item>
	/// <item><term>Batch node commands</term><description>They have
	/// <see cref="CommandOrigin.UserCall"/> (they record attempt metrics), but they never
	/// complete the call as a success: only point commands own a call (CommandOwnsCall). The
	/// batch executor completes it. A failed sync node command marks the call failed, as the
	/// batch exception does.</description></item>
	/// <item><term>Transaction commands</term><description>They have
	/// <see cref="CommandOrigin.Internal"/>. In the async path they never complete the call.
	/// The user's own command (a transaction write) or the commit coordinator does.</description></item>
	/// <item><term>Disable, re-enable, client close</term><description>The call holds its own store. An unsampled call is the shared <see cref="Unsampled"/> object: every method is a no-op and writes no field.
	/// No registry of open calls exists. A completion that arrives after the store is frozen is
	/// ignored. A call that never completes is dropped. It cannot leak or block.</description></item>
	/// </list>
	/// </summary>
	internal sealed class MetricsCall
	{
		/// <summary>
		/// The call of a call that is not sampled. It is shared, so every method does nothing and
		/// writes no field.
		/// </summary>
		internal static readonly MetricsCall Unsampled = new();

		private const int Open = 0;
		private const int Deferred = 1;
		private const int Done = 2;

		private readonly MetricsStore store;
		private readonly MetricsOperation operation;
		private readonly ApiExecutionMode executionMode;
		private readonly long startTimestamp;
		private readonly bool sampled;
		private readonly bool queryMetrics;
		private int state;
		private volatile bool successfulWork;

		private MetricsCall()
		{
			operation = MetricsOperation.Uninstrumented;
		}

		/// <summary>
		/// A sampled API call.
		/// </summary>
		internal MetricsCall(
			MetricsStore store,
			MetricsOperation operation,
			ApiExecutionMode executionMode)
		{
			this.store = store;
			this.operation = operation;
			this.executionMode = executionMode;
			sampled = true;
			queryMetrics = operation == MetricsOperation.Query;
			startTimestamp = !IsCountOnly(operation)
				? store.Clock.GetTimestamp()
				: 0;
		}

		/// <summary>
		/// A call made for one command that runs outside an API scope. It never completes as a call.
		/// </summary>
		internal MetricsCall(MetricsStore store, bool sampled, bool queryMetrics)
		{
			this.store = store;
			this.sampled = sampled;
			this.queryMetrics = queryMetrics;
			operation = MetricsOperation.Uninstrumented;
		}

		/// <summary>
		/// CountOnly counts only the sampled command. CountOnlyData also counts API usage,
		/// because the call runs a data command. Neither records latency or attempts.
		/// </summary>
		private static bool IsCountOnly(MetricsOperation operation) =>
			operation == MetricsOperation.CountOnly ||
			operation == MetricsOperation.CountOnlyData;

		internal bool Sampled => sampled;
		internal bool QueryMetricsEnabled => queryMetrics;
		internal bool CountOnly => IsCountOnly(operation);
		internal bool CommandOwnsCall =>
			executionMode == ApiExecutionMode.Deferred &&
			(operation == MetricsOperation.Read ||
				operation == MetricsOperation.Write);

		/// <summary>
		/// Start one RPC attempt. A call that is not sampled, and a count-only call, record no
		/// attempt, so the result is null. The namespace list is null when the attempt has one
		/// namespace. A carried start of 0 reads the clock. Another value is the start of the
		/// first attempt of a batch sub-batch that retries on the same node.
		/// </summary>
		internal MetricsAttempt BeginAttempt(
			string ns,
			IReadOnlyList<string> namespaces,
			LatencyType latencyType,
			long carriedStart = 0)
		{
			return sampled && !IsCountOnly(operation)
				? new MetricsAttempt(store, ns, namespaces, latencyType, carriedStart)
				: null;
		}

		internal void AddRetry()
		{
			if (sampled)
			{
				store.AddCommandRetry();
			}
		}

		internal void AddBatchPartialFailure()
		{
			if (sampled)
			{
				store.AddBatchPartialFailure();
			}
		}

		internal void AddQueryRecordsQueued(int delta)
		{
			if (queryMetrics)
			{
				store.AddQueryRecordsQueued(delta);
			}
		}

		internal void AddQueryServers(int delta)
		{
			if (queryMetrics)
			{
				store.AddQueryServersConcurrent(delta);
			}
		}

		/// <summary>
		/// The iterator (query or scan executor) completes this call. The API scope must not.
		/// </summary>
		internal void DeferCompletionToIterator()
		{
			Defer();
		}

		/// <summary>
		/// The async command completes this call. The sync API scope must not.
		/// </summary>
		internal void DeferCompletionToAsyncCommand()
		{
			Defer();
		}

		internal void MarkSuccessfulWork()
		{
			if (store != null)
			{
				successfulWork = true;
			}
		}

		internal void CompleteSuccess()
		{
			if (TryComplete() && startTimestamp != 0)
			{
				store.RecordCallSuccess(operation, startTimestamp);
			}
		}

		internal void CompleteFailure()
		{
			TryComplete();
		}

		internal void CompleteAbandoned()
		{
			if (TryComplete() &&
				sampled &&
				operation == MetricsOperation.Query)
			{
				store.AddQueryAbandoned();
			}
		}

		/// <summary>
		/// End of the API scope. It completes a call that nobody deferred.
		/// </summary>
		internal void EndScope()
		{
			if (store == null || Volatile.Read(ref state) != Open)
			{
				return;
			}

			if (successfulWork)
			{
				CompleteSuccess();
			}
			else
			{
				CompleteFailure();
			}
		}

		private void Defer()
		{
			if (store != null)
			{
				Interlocked.CompareExchange(ref state, Deferred, Open);
			}
		}

		private bool TryComplete()
		{
			if (store == null)
			{
				return false;
			}

			int current = Volatile.Read(ref state);

			while (current != Done)
			{
				int previous = Interlocked.CompareExchange(ref state, Done, current);

				if (previous == current)
				{
					return true;
				}
				current = previous;
			}
			return false;
		}
	}

	/// <summary>
	/// The call of the API scope that is active on a thread, with the cluster it belongs to.
	/// Delegation makes a nested API method join the outer call instead of starting its own.
	/// </summary>
	internal readonly struct MetricsScope
	{
		internal readonly Cluster Cluster;
		internal readonly MetricsCall Call;
		internal readonly bool Delegation;

		internal MetricsScope(Cluster cluster, MetricsCall call, bool delegation)
		{
			Cluster = cluster;
			Call = call;
			Delegation = delegation;
		}
	}

	internal struct ApiMetricsCall : IDisposable
	{
		private readonly Cluster cluster;
		private readonly MetricsScope previous;
		private readonly MetricsCall owned;

		internal ApiMetricsCall(
			Cluster cluster,
			MetricsScope previous,
			MetricsCall owned)
		{
			this.cluster = cluster;
			this.previous = previous;
			this.owned = owned;
		}

		internal void DeferCompletionToIterator()
		{
			owned?.DeferCompletionToIterator();
		}

		public void Dispose()
		{
			cluster?.EndApiMetricsCall(previous, owned);
		}
	}

	/// <summary>
	/// One RPC attempt of a sampled call. It ends once, as a success or as a failure.
	/// </summary>
	internal sealed class MetricsAttempt
	{
		private const int Succeeded = 1;
		private const int Failed = 2;

		private readonly MetricsStore store;
		private readonly string ns;
		private readonly IReadOnlyList<string> namespaces;
		private readonly string bytesNamespace;
		private readonly BatchRowBytes rowBytes;
		private readonly LatencyType latencyType;
		private readonly long startTimestamp;
		private long bytesIn;
		private long bytesOut;
		private int terminal;

		internal MetricsAttempt(
			MetricsStore store,
			string ns,
			IReadOnlyList<string> namespaces,
			LatencyType latencyType,
			long carriedStart)
		{
			this.store = store;
			this.ns = ns;
			this.namespaces = NormalizeNamespaces(namespaces);
			bytesNamespace = this.namespaces == null
				? ns
				: this.namespaces.Count > 1 ? string.Empty : this.namespaces[0];
			rowBytes = this.namespaces?.Count > 1 ? new BatchRowBytes(this.namespaces) : null;
			this.latencyType = latencyType;
			startTimestamp = carriedStart != 0 ? carriedStart : store.Clock.GetTimestamp();
		}

		internal long StartTimestamp => startTimestamp;

		/// <summary>
		/// The row bytes of a batch that spans several namespaces. Null for any other attempt.
		/// </summary>
		internal BatchRowBytes RowBytes => rowBytes;

		internal void AddBytes(long inCount, long outCount)
		{
			Interlocked.Add(ref bytesIn, inCount);
			Interlocked.Add(ref bytesOut, outCount);
		}

		internal bool TrySucceed(Node node)
		{
			if (Interlocked.CompareExchange(ref terminal, Succeeded, 0) != 0)
			{
				return false;
			}

			if (node != null && !store.Frozen)
			{
				store.RecordAttemptSuccess(
					node,
					ns,
					namespaces,
					bytesNamespace,
					rowBytes,
					latencyType,
					store.Clock.GetElapsedNanoseconds(startTimestamp),
					Volatile.Read(ref bytesIn),
					Volatile.Read(ref bytesOut));
			}
			return true;
		}

		internal bool TryFail(
			Node node,
			AerospikeException exception,
			bool clientTimeout)
		{
			if (exception?.Result == ResultCode.KEY_NOT_FOUND_ERROR)
			{
				return TrySucceed(node);
			}

			if (Interlocked.CompareExchange(ref terminal, Failed, 0) != 0)
			{
				return false;
			}

			MetricsFailure failure = Classify(exception);

			if (node != null &&
				(ns != null || namespaces != null) &&
				failure != MetricsFailure.None)
			{
				store.RecordAttemptFailure(node, ns, namespaces, failure, clientTimeout);
			}
			return true;
		}

		internal void RecordBatchRecordFailure(
			Node node,
			string recordNamespace,
			int resultCode)
		{
			if (node == null || Volatile.Read(ref terminal) != 0)
			{
				return;
			}

			MetricsFailure failure = ClassifyResult(resultCode);

			if (failure != MetricsFailure.None)
			{
				store.RecordBatchRecordFailure(node, recordNamespace, failure);
			}
		}

		private static IReadOnlyList<string> NormalizeNamespaces(
			IReadOnlyList<string> namespaces)
		{
			return namespaces != null && namespaces.Count != 0
				? Array.AsReadOnly(
					namespaces
						.Select(value => value ?? string.Empty)
						.Distinct(StringComparer.Ordinal)
						.ToArray())
				: null;
		}

		private static MetricsFailure Classify(AerospikeException exception)
		{
			if (exception == null)
			{
				return MetricsFailure.Error;
			}

			return ClassifyResult(exception.Result);
		}

		private static MetricsFailure ClassifyResult(int resultCode)
		{
			return resultCode switch
			{
				ResultCode.OK => MetricsFailure.None,
				ResultCode.KEY_NOT_FOUND_ERROR => MetricsFailure.None,
				ResultCode.TIMEOUT => MetricsFailure.Timeout,
				ResultCode.KEY_BUSY => MetricsFailure.KeyBusy,
				ResultCode.RECORD_TOO_BIG => MetricsFailure.RecordTooBig,
				ResultCode.DEVICE_OVERLOAD => MetricsFailure.DeviceOverload,
				ResultCode.INVALID_NODE_ERROR => MetricsFailure.None,
				ResultCode.MAX_ERROR_RATE => MetricsFailure.None,
				ResultCode.NO_MORE_CONNECTIONS => MetricsFailure.None,
				_ => MetricsFailure.Error
			};
		}
	}

	/// <summary>
	/// The request and response row bytes of one attempt of a batch that spans several
	/// namespaces, by namespace. On success, the bytes of the attempt are split between the
	/// namespaces in proportion to these row bytes. The row bytes are weights only: the 8-byte
	/// proto headers, the end message and the compression framing belong to no row. An attempt
	/// that has one namespace, or is not sampled, has no object of this type.
	/// </summary>
	internal sealed class BatchRowBytes
	{
		private readonly IReadOnlyList<string> names;
		private readonly long[] rowOut;
		private readonly long[] rowIn;
		private string inNamespace;

		/// <param name="names">The distinct namespaces of the attempt, in the order of the split.</param>
		internal BatchRowBytes(IReadOnlyList<string> names)
		{
			this.names = names;
			rowOut = new long[names.Count];
			rowIn = new long[names.Count];
		}

		/// <summary>
		/// Add the bytes of one request row to its namespace. A null or unknown namespace adds nothing.
		/// </summary>
		internal void AddOut(string ns, long bytes)
		{
			int index = IndexOf(ns);

			if (index >= 0)
			{
				rowOut[index] += bytes;
			}
		}

		/// <summary>
		/// Set the namespace of the response row that the parser reads now.
		/// </summary>
		internal void BeginInRow(string ns)
		{
			inNamespace = ns;
		}

		/// <summary>
		/// Add the bytes of the response row that <see cref="BeginInRow"/> started. A row with no
		/// namespace adds nothing.
		/// </summary>
		internal void EndInRow(long bytes)
		{
			int index = IndexOf(inNamespace);

			if (index >= 0)
			{
				rowIn[index] += bytes;
			}
			inNamespace = null;
		}

		/// <summary>
		/// The share of <paramref name="actual"/> for the cumulative row bytes <paramref name="through"/>
		/// of the total <paramref name="total"/>, rounded down. The total must be above 0, and
		/// <paramref name="through"/> must not be above it.
		/// </summary>
		internal static long Prorate(long actual, long through, long total)
		{
			// The remainder term can pass the range of a long.
			return (actual / total) * through +
				(long)((UInt128)(ulong)(actual % total) * (ulong)through / (ulong)total);
		}

		/// <summary>
		/// Add the actual bytes of the attempt to the counters, split by row bytes, so that the
		/// parts add up to the actual bytes. A direction with no row bytes adds its actual bytes to
		/// <paramref name="ownNamespace"/>. The caller holds the node lock.
		/// </summary>
		internal void Record(
			Counter bytesInCounter,
			Counter bytesOutCounter,
			string ownNamespace,
			long bytesIn,
			long bytesOut)
		{
			Record(bytesInCounter, ownNamespace, bytesIn, rowIn);
			Record(bytesOutCounter, ownNamespace, bytesOut, rowOut);
		}

		private void Record(Counter counter, string ownNamespace, long actual, long[] rows)
		{
			long sum = 0;

			foreach (long row in rows)
			{
				sum += row;
			}

			if (sum == 0)
			{
				counter?.Increment(ownNamespace, actual);
				return;
			}

			long cumulative = 0;
			long recorded = 0;

			for (int i = 0; i < names.Count; i++)
			{
				cumulative += rows[i];
				long through = Prorate(actual, cumulative, sum);
				counter?.Increment(names[i], through - recorded);
				recorded = through;
			}
		}

		private int IndexOf(string ns)
		{
			if (ns != null)
			{
				for (int i = 0; i < names.Count; i++)
				{
					if (string.Equals(names[i], ns, StringComparison.Ordinal))
					{
						return i;
					}
				}
			}
			return -1;
		}
	}

	/// <summary>
	/// One connection open: from the connect start to the first success or failure. The object is
	/// shared by the code that opens, secures and authenticates the connection, so it is a class.
	/// A null reference means that metrics are off. A node of null means that the connection is
	/// opened for validation, not for a node pool.
	/// </summary>
	internal sealed class ConnectionOpen
	{
		private const int TerminalMask = 3;
		private const int Succeeded = 1;
		private const int Failed = 2;
		private const int Canceled = 3;
		private const int TlsRecorded = 4;
		private const int AuthRecorded = 8;

		private readonly MetricsStore store;
		private readonly MetricsSettings runtimeConfig;
		private readonly long startTimestamp;
		private readonly Node node;
		private int state;

		internal ConnectionOpen(
			MetricsStore store,
			MetricsSettings runtimeConfig,
			long startTimestamp,
			Node node)
		{
			this.store = store;
			this.runtimeConfig = runtimeConfig;
			this.startTimestamp = startTimestamp;
			this.node = node;
		}

		internal void Succeed(Node completedNode)
		{
			if (!store.Frozen &&
				TrySetTerminal(Succeeded))
			{
				Node target = node ?? completedNode;
				store.AddConnectionOpenedAdmitted(target);
				store.CompleteConnectionAdmitted(
					target,
					startTimestamp,
					runtimeConfig);
			}
		}

		internal void Fail(ConnectionFailurePhase phase)
		{
			if (!store.Frozen && TrySetTerminal(Failed))
			{
				if (runtimeConfig.OperationalEnabled)
				{
					RecordFailure(ConnectionFailurePhase.Open, true);
					RecordPhase(phase);
				}
			}
		}

		/// <summary>
		/// Record the TLS or auth phase of a failure before the open ends. The open still ends
		/// with <see cref="Fail"/>.
		/// </summary>
		internal void FailPhase(ConnectionFailurePhase phase)
		{
			if (!store.Frozen &&
				(Volatile.Read(ref state) & TerminalMask) == 0)
			{
				RecordPhase(phase);
			}
		}

		internal void Cancel()
		{
			TrySetTerminal(Canceled);
		}

		private bool TrySetTerminal(int terminal)
		{
			while (true)
			{
				int current = Volatile.Read(ref state);

				if ((current & TerminalMask) != 0)
				{
					return false;
				}

				if (Interlocked.CompareExchange(
					ref state,
					current | terminal,
					current) == current)
				{
					return true;
				}
			}
		}

		private void RecordPhase(ConnectionFailurePhase phase)
		{
			if (!runtimeConfig.OperationalEnabled)
			{
				return;
			}

			int bit = phase switch
			{
				ConnectionFailurePhase.Tls => TlsRecorded,
				ConnectionFailurePhase.Auth => AuthRecorded,
				_ => 0
			};

			if (bit == 0)
			{
				return;
			}

			while (true)
			{
				int current = Volatile.Read(ref state);

				if ((current & bit) != 0)
				{
					return;
				}

				if (Interlocked.CompareExchange(
					ref state,
					current | bit,
					current) == current)
				{
					RecordFailure(phase, false);
					return;
				}
			}
		}

		private void RecordFailure(ConnectionFailurePhase phase, bool opening)
		{
			if (node != null)
			{
				store.AddNodeConnectionFailureAdmitted(node, phase, opening);
			}
			else
			{
				store.AddCapturedConnectionFailureAdmitted(phase, opening);
			}
		}
	}
}
