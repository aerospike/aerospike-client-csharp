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

namespace Aerospike.Client
{
	internal sealed partial class MetricsManager
	{
		internal void ApplyConfiguration(
			Cluster cluster,
			MetricsPolicy candidatePolicy,
			MetricsPolicy previousPolicy,
			bool desiredEnabled,
			DeliveryCandidate deliveryCandidate,
			string publicationAppId)
		{
			if (!cluster.MetricsEnabled && desiredEnabled)
			{
				EnableCandidate(
					cluster,
					candidatePolicy,
					true,
					deliveryCandidate,
					publicationAppId,
					true);
			}
			else if (cluster.MetricsEnabled && !desiredEnabled)
			{
				DisableInternal(cluster);
				cluster.MetricsPolicy = candidatePolicy;
			}
			else if (cluster.MetricsEnabled)
			{
				if (candidatePolicy.restartRequired)
				{
					ReconfigureInternal(
						cluster,
						candidatePolicy,
						deliveryCandidate,
						publicationAppId,
						true);
				}
				else
				{
					MetricsStore currentStore = store;
					MetricsRuntimeConfig replacement;
					MetricsPublication candidatePublication;

					try
					{
						replacement = currentStore.CreateConfig(candidatePolicy);
						candidatePublication = PreparePublication(
							cluster,
							currentStore,
							replacement,
							candidatePolicy,
							publicationAppId,
							true);
					}
					catch
					{
						AbortDelivery(cluster, deliveryCandidate, false);
						throw;
					}
					QuiesceDelivery(cluster, deliveryCandidate);

					try
					{
						CommitDelivery(cluster, deliveryCandidate);
					}
					catch
					{
						AbortDelivery(cluster, deliveryCandidate, true);
						throw;
					}

					// Memory commit: nothing below can fail.
					currentStore.Reshape(replacement);
					cluster.MetricsPolicy = candidatePolicy;
					Publish(candidatePublication);
				}
			}
			else
			{
				cluster.MetricsPolicy = candidatePolicy;
			}
		}

		private void EnableInternal(Cluster cluster, MetricsPolicy policy)
		{
			if (cluster.MetricsEnabled)
			{
				ReconfigureInternal(cluster, policy);
			}
			else
			{
				EnableCandidate(cluster, policy);
			}
		}

		private void EnableCandidate(
			Cluster cluster,
			MetricsPolicy policy,
			bool publish = true,
			DeliveryCandidate deliveryCandidate = null,
			string publicationAppId = null,
			bool overridePublicationAppId = false)
		{
			policy.Validate();
			IMetricsListener listener = policy.Listener;
			MetricsPolicy previousPolicy = cluster.MetricsPolicy;
			deliveryCandidate ??=
				PrepareDelivery(cluster, policy, previousPolicy);
			QuiesceDelivery(cluster, deliveryCandidate);
			ResetProcessSamplers();

			// Every off-to-on edge starts a new store. A call that began in an
			// earlier session holds that session's frozen store and cannot write here.
			MetricsStore candidateStore = CreateStore(policy);
			Node[] nodeArray = cluster.Nodes;
			MetricsPublication candidatePublication;

			try
			{
				candidatePublication = publish
					? PreparePublication(
						cluster,
						candidateStore,
						candidateStore.RuntimeConfig,
						policy,
						publicationAppId,
						overridePublicationAppId)
					: null;
			}
			catch
			{
				AbortDelivery(cluster, deliveryCandidate, true);
				throw;
			}

			try
			{
				listener?.OnEnable(cluster, policy);
				CommitDelivery(cluster, deliveryCandidate);
			}
			catch (Exception enableException)
			{
				List<Exception> failures = [enableException];

				try
				{
					listener?.OnDisable(cluster);
				}
				catch (Exception cleanupException)
				{
					failures.Add(cleanupException);
				}
				AbortDelivery(cluster, deliveryCandidate, true);
				throw failures.Count == 1
					? enableException
					: new AggregateException(
						"Metrics listener activation cleanup or rollback failed.",
						failures);
			}

			// Memory commit: nothing below can fail.
			foreach (Node node in nodeArray)
			{
				candidateStore.AdmitNode(node);
			}
			cluster.metricsListener = listener;
			cluster.MetricsPolicy = policy;
			store = candidateStore;
			Publish(candidatePublication);
			cluster.MetricsEnabled = true;
			ClearFrozenSnapshot();
			FrozenCpuPercent = 0;
			FrozenMemoryBytes = 0;
			cluster.MetricsPolicy.restartRequired = false;
		}

		private void DisableInternal(Cluster cluster)
		{
			if (!cluster.MetricsEnabled)
			{
				return;
			}

			MetricsStore currentStore = store;
			cluster.metricsStopping = true;
			MetricsReporter reporter = Reporter;
			if (reporter != null)
			{
				RunOutsideMetricsLock(cluster, reporter.Quiesce);
			}

			try
			{
				cluster.metricsListener?.OnDisable(cluster);
			}
			catch (Exception disableException)
			{
				try
				{
					cluster.metricsListener?.OnEnable(
						cluster,
						cluster.MetricsPolicy);
				}
				catch (Exception rollbackException)
				{
					FailClosed(cluster, currentStore);
					throw new AggregateException(
						"Metrics listener disable and rollback both failed.",
						disableException,
						rollbackException);
				}
				cluster.metricsStopping = false;
				if (reporter != null)
				{
					ScheduleReporterResume(cluster, reporter);
				}
				throw;
			}

			RetireInactiveNodes(cluster);
			currentStore.Freeze();
			MetricsSnapshot finalSnapshot = BuildSnapshot(
				cluster,
				true,
				true);
			FrozenCpuPercent = finalSnapshot.Cluster.CpuPercent;
			FrozenMemoryBytes = finalSnapshot.Cluster.MemoryBytes;
			FreezeSnapshot(finalSnapshot);

			ExportFinalAndStop(cluster, finalSnapshot);

			foreach (Node node in cluster.Nodes)
			{
				node.DisableMetrics();
			}
			cluster.MetricsEnabled = false;
			cluster.metricsStopping = false;
		}

		private void ReconfigureInternal(
			Cluster cluster,
			MetricsPolicy policy,
			DeliveryCandidate deliveryCandidate = null,
			string publicationAppId = null,
			bool overridePublicationAppId = false)
		{
			policy.Validate();
			MetricsPolicy previousPolicy = cluster.MetricsPolicy;
			IMetricsListener previousListener = cluster.metricsListener;
			IMetricsListener listener = policy.Listener;
			MetricsStore currentStore = store;
			deliveryCandidate ??=
				PrepareDelivery(cluster, policy, previousPolicy);
			MetricsRuntimeConfig replacement;
			MetricsPublication candidatePublication;

			try
			{
				replacement = currentStore.CreateConfig(policy);
				candidatePublication = PreparePublication(
					cluster,
					currentStore,
					replacement,
					policy,
					publicationAppId,
					overridePublicationAppId);
			}
			catch
			{
				AbortDelivery(cluster, deliveryCandidate, false);
				throw;
			}
			QuiesceDelivery(cluster, deliveryCandidate);

			try
			{
				previousListener?.OnDisable(cluster);
				listener?.OnEnable(cluster, policy);
				CommitDelivery(cluster, deliveryCandidate);
			}
			catch (Exception reconfigureException)
			{
				List<Exception> failures = [reconfigureException];

				try
				{
					listener?.OnDisable(cluster);
				}
				catch (Exception cleanupException)
				{
					failures.Add(cleanupException);
				}
				try
				{
					previousListener?.OnEnable(cluster, previousPolicy);
				}
				catch (Exception rollbackException)
				{
					failures.Add(rollbackException);
					FailClosed(cluster, currentStore);
				}
				AbortDelivery(
					cluster,
					deliveryCandidate,
					cluster.MetricsEnabled);
				throw failures.Count == 1
					? reconfigureException
					: new AggregateException(
						"Metrics listener reconfiguration cleanup or rollback failed.",
						failures);
			}

			// Memory commit: nothing below can fail.
			currentStore.Reshape(replacement);
			cluster.metricsListener = listener;
			cluster.MetricsPolicy = policy;
			Publish(candidatePublication);
			policy.restartRequired = false;
		}

		internal void FailClosed(Cluster cluster, MetricsStore currentStore)
		{
			cluster.MetricsEnabled = false;
			cluster.metricsStopping = false;
			StopDelivery(cluster);

			foreach (Node node in cluster.Nodes)
			{
				node.DisableMetrics();
			}
			currentStore?.Freeze();
		}

		private static MetricsPublication PreparePublication(
			Cluster cluster,
			MetricsStore target,
			MetricsRuntimeConfig replacement,
			MetricsPolicy policy,
			string publicationAppId,
			bool overridePublicationAppId)
		{
			return target == null
				? null
				: cluster.CreateMetricsPublication(
					target,
					replacement,
					policy,
					publicationAppId,
					overridePublicationAppId);
		}

		private void Publish(MetricsPublication candidate)
		{
			if (candidate != null)
			{
				publication = candidate;
			}
		}
	}
}
