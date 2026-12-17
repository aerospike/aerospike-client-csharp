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
		/// <summary>
		/// The metrics of a node name for this session. One object serves every node of that
		/// name. A name that departed earlier continues from its final copy (a rejoin).
		/// </summary>
		internal NodeMetrics GetOrAddNode(string name)
		{
			name ??= string.Empty;

			if (nodes.TryGetValue(name, out NodeMetrics existing))
			{
				return existing;
			}

			lock (createLock)
			{
				if (nodes.TryGetValue(name, out existing))
				{
					return existing;
				}

				NodeMetrics created = new(this, config.Shape);

				lock (departedLock)
				{
					if (departed.Remove(name, out DepartedEntry copy))
					{
						created.AddFrom(copy.Final);
					}
				}
				nodes[name] = created;
				return created;
			}
		}

		/// <summary>
		/// The private metrics of a node that is not yet admitted. Nothing registers them.
		/// </summary>
		internal NodeMetrics CreateDetached()
		{
			return new NodeMetrics(this, config.Shape, true);
		}

		/// <summary>
		/// Admit a node: merge its private metrics into the object of its name and
		/// switch the node to that object. The node is bound first, so a write between the
		/// two steps reaches the entry and not nothing. The private object moves out of the node
		/// with one exchange, so a concurrent <c>Node.Close()</c> and this call cannot both use
		/// it. A write that read the private object before the exchange and writes after the
		/// merge is lost (a bounded limitation of rule 12).
		/// </summary>
		internal NodeMetrics AdmitNode(Node node)
		{
			NodeMetrics entry = GetOrAddNode(node.Name);

			// The node belongs to this session now. A retire mark from an earlier session
			// does not apply.
			node.ClearMetricsRetired();
			node.BindMetrics(entry);
			NodeMetrics detached = node.TakePrivateMetrics();

			if (detached != null && ReferenceEquals(detached.Store, this))
			{
				entry.AddFrom(detached);
				Interlocked.Add(ref connectionsOpened, detached.OpenedCount);
				Interlocked.Add(ref connectionsClosed, detached.ClosedCount);
			}
			return entry;
		}

		/// <summary>
		/// A node that closes before admission hands its connection failures to the
		/// validation counters. The caller moved the private object out of the node first, so
		/// this runs at most once for a node.
		/// </summary>
		internal void AddDiscardedNodeFailures(NodeMetrics detached)
		{
			if (Frozen)
			{
				return;
			}
			MetricsNodeView view = detached.Read(string.Empty);
			Interlocked.Add(ref connectionOpenFailures, view.OpenFailures);
			Interlocked.Add(ref connectionTlsFailures, view.TlsHandshakeFailures);
			Interlocked.Add(ref connectionAuthFailures, view.AuthFailures);
		}

		/// <summary>
		/// The object that receives the node-level writes of a node. A node that is bound to
		/// this store writes to its own object. A retired object ignores the writes itself. A node
		/// that closed before admission has no object and no target: a write must not create a
		/// live entry or take a pending departed line. Any other node that is not bound to this
		/// store writes to the object of its name.
		/// </summary>
		private NodeMetrics ResolveNode(Node node)
		{
			NodeMetrics bound = node.GetMetrics();

			if (bound != null && ReferenceEquals(bound.Store, this))
			{
				return bound;
			}

			if (bound == null && !node.Active)
			{
				return null;
			}
			return GetOrAddNode(node.Name);
		}
	}
}
