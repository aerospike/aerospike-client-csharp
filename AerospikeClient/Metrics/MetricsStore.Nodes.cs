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
	internal sealed partial class MetricsStore
	{
		internal MetricsNodeGeneration RegisterNode(Node node)
		{
			MetricsRuntimeConfig current = config;
			MetricsNodeGeneration generation = nodes.GetOrAdd(
				node,
				key =>
				{
					lock (createLock)
					{
						MetricsNodeGeneration created = new(
							this,
							key.Name,
							current);
						nodeNames.GetOrAdd(
							created.Name,
							name => new MetricsNodeNameState()).Add(created);
						return created;
					}
				});
			generation.Collector.EnsureShape(current.Shape);
			return generation;
		}

		internal void AdmitNode(Node node)
		{
			MetricsNodeGeneration generation = RegisterNode(node);
			nodeNames[generation.Name].Admit(generation);
		}

		internal NodeMetrics CreateNodeMetrics(Node node, MetricsPolicy policy)
		{
			RegisterNode(node);
			return new NodeMetrics(policy);
		}

		internal MetricsNodeCollector GetNode(Node node)
		{
			return GetNode(node, config);
		}

		private MetricsNodeCollector GetNode(Node node, MetricsRuntimeConfig expected)
		{
			MetricsNodeGeneration generation = RegisterNode(node);

			if (node.Active && node.MetricsWasAdmitted)
			{
				nodeNames[generation.Name].Admit(generation);
			}
			generation.Collector.EnsureShape(expected.Shape);
			return generation.Collector;
		}
	}
}
