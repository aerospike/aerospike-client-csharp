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
		/// <summary>
		/// Attach the nodes that joined the cluster. This runs after the node array is
		/// published. It only moves objects between dictionaries and cannot fail.
		/// </summary>
		internal void OnNodesAdded(Cluster cluster, IEnumerable<Node> added)
		{
			MetricsStore target = store;

			foreach (Node node in added)
			{
				if (cluster.MetricsEnabled && target != null)
				{
					target.AdmitNode(node);
				}
				else
				{
					// Metrics are off: drop the private object of a node that was created
					// while they were on.
					node.TakePrivateMetrics();
				}
			}
		}

		/// <summary>
		/// A node left the cluster. <c>node.Close()</c> already ran, so the close counters
		/// are in the final copy.
		/// </summary>
		internal void OnNodeRemoved(Node node)
		{
			if (!node.TryMarkMetricsRetired())
			{
				return;
			}

			MetricsStore departureStore = store ?? publication?.Store;

			if (departureStore == null)
			{
				return;
			}

			// Final counters are copied here. Writes that arrive after this point (commands
			// still running on the removed node) are not exported. This matches the Java SDK
			// and the C client.
			departureStore.RetireNode(
				node.Name,
				node.address.Address.ToString(),
				node.address.Port,
				node.GetErrorRate(),
				MetricsNodeFile.Capture(node));
		}

		/// <summary>
		/// Retire the nodes that are inactive but still in the node array.
		/// </summary>
		internal void RetireInactiveNodes(Cluster cluster)
		{
			foreach (Node node in cluster.Nodes)
			{
				if (!node.Active)
				{
					node.Close();
					OnNodeRemoved(node);
				}
			}
		}
	}
}
