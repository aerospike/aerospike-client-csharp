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
			out MetricsRuntimeConfig runtimeConfig)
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

		internal bool TryStartRecover()
		{
			return !Frozen && config.OperationalEnabled;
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
			MetricsRuntimeConfig runtimeConfig)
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
				EnsureTend(config).Histogram.AddNanoseconds(
					Clock.GetElapsedNanoseconds(startTimestamp));
			}
		}

		// Write-path forward-only guard; snapshots copy tendDuration directly.
		private HistogramState EnsureTend(MetricsRuntimeConfig expected)
		{
			HistogramState current = tendDuration;

			if (!current.Shape.ShouldReplaceWith(expected.Shape))
			{
				return current;
			}

			lock (tendLock)
			{
				current = tendDuration;

				if (current.Shape.ShouldReplaceWith(expected.Shape))
				{
					current = new HistogramState(expected.Shape);
					tendDuration = current;
				}
				return current;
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
			if (config.OperationalEnabled && node != null)
			{
				ResolveNode(node)?.AddConnectionFailure(phase, opening);
			}
		}

		internal void AddRecoverEnqueued()
		{
			if (!Frozen)
			{
				AddRecoverEnqueuedAdmitted();
			}
		}

		internal void AddRecoverEnqueuedAdmitted()
		{
			if (config.OperationalEnabled)
			{
				AddCapturedRecoverEnqueuedAdmitted();
			}
		}

		internal void AddCapturedRecoverEnqueuedAdmitted()
		{
			Interlocked.Increment(ref recoverEnqueued);
		}

		internal void AddRecoverCompleted()
		{
			if (!Frozen)
			{
				AddRecoverCompletedAdmitted();
			}
		}

		internal void AddRecoverCompletedAdmitted()
		{
			if (config.OperationalEnabled)
			{
				AddCapturedRecoverCompletedAdmitted();
			}
		}

		internal void AddCapturedRecoverCompletedAdmitted()
		{
			Interlocked.Increment(ref recoverCompleted);
		}

		internal void AddRecoverAborted()
		{
			if (!Frozen)
			{
				AddRecoverAbortedAdmitted();
			}
		}

		internal void AddRecoverAbortedAdmitted()
		{
			if (config.OperationalEnabled)
			{
				AddCapturedRecoverAbortedAdmitted();
			}
		}

		internal void AddCapturedRecoverAbortedAdmitted()
		{
			Interlocked.Increment(ref recoverAborted);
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
			MetricsRuntimeConfig current)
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
	}
}
