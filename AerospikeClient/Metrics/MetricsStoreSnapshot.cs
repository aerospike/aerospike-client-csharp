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
		long ShapeGeneration,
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
		internal MetricsRuntimeConfig Config { get; init; }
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

	internal enum ConnectionFailurePhase
	{
		Open,
		Tls,
		Auth
	}

	internal sealed class MetricsDepartureToken
	{
		internal readonly MetricsStore Store;
		internal readonly IReadOnlyList<(string Name, long Revision)> Revisions;
		internal readonly long TruncationGeneration;

		internal MetricsDepartureToken(
			MetricsStore store,
			IEnumerable<(string Name, long Revision)> revisions,
			long truncationGeneration)
		{
			Store = store;
			Revisions = Array.AsReadOnly(revisions.ToArray());
			TruncationGeneration = truncationGeneration;
		}
	}

	internal sealed class MetricsDepartedNodeCapture
	{
		internal readonly string Name;
		internal readonly string Address;
		internal readonly int Port;
		internal readonly int ErrorRate;
		internal readonly MetricsNodeView View;
		internal readonly MetricsNodeFile File;

		internal MetricsDepartedNodeCapture(
			string name,
			string address,
			int port,
			int errorRate,
			MetricsNodeView view,
			MetricsNodeFile file)
		{
			Name = name;
			Address = address;
			Port = port;
			ErrorRate = errorRate;
			View = view;
			File = file;
		}
	}

	internal sealed class MetricsDepartureCapture
	{
		internal static readonly MetricsDepartureCapture Empty = new(
			Array.Empty<MetricsDepartedNodeCapture>(),
			false,
			null);

		internal readonly IReadOnlyList<MetricsDepartedNodeCapture> Nodes;
		internal readonly bool PossiblyTruncated;
		internal readonly MetricsDepartureToken Token;

		internal MetricsDepartureCapture(
			IEnumerable<MetricsDepartedNodeCapture> nodes,
			bool possiblyTruncated,
			MetricsDepartureToken token)
		{
			Nodes = Array.AsReadOnly(nodes.ToArray());
			PossiblyTruncated = possiblyTruncated;
			Token = token;
		}
	}
}
