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
	internal sealed partial class MetricsStore
	{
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

			MetricsRuntimeConfig current = config;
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
			MetricsRuntimeConfig current = config;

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
			MetricsRuntimeConfig current = config;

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
			MetricsRuntimeConfig current = config;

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
			MetricsRuntimeConfig current = config;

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
			MetricsRuntimeConfig current = config;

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
	}
}
