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
using System.Runtime.CompilerServices;
using System.Text;

namespace Aerospike.Client
{
	public sealed class Peers
	{
		public readonly List<Peer> peers;
		public readonly Dictionary<string, Node> nodes;
		public readonly HashSet<Node> removeNodes;
		/// <summary>
		/// Nodes to remove by reference. <see cref="Node"/> equality is by name, so a move that
		/// replaces a node must not collapse the old and new instances in one set.
		/// </summary>
		internal readonly HashSet<Node> nodesToRemove;
		private readonly HashSet<Host> invalidHosts;
		/// <summary>
		/// Maps validated node name to the peer node name that first collided with it this tend.
		/// </summary>
		internal readonly Dictionary<string, string> collided;
		public int refreshCount;
		public bool genChanged;
		/// <summary>
		/// True when a live node's advertised host list changed this tend (view-change notify).
		/// </summary>
		internal bool addressChanged;

		public Peers(int peerCapacity)
		{
			peers = new List<Peer>(peerCapacity);
			nodes = new Dictionary<string, Node>();
			invalidHosts = new HashSet<Host>();
			removeNodes = new HashSet<Node>();
			nodesToRemove = new HashSet<Node>(ReferenceEqualityComparer<Node>.Instance);
			collided = new Dictionary<string, string>();
		}

		/// <summary>
		/// Mark node for removal. Nodes are equal by name, so the node is also kept by reference.
		/// </summary>
		internal void RemoveNode(Node node)
		{
			removeNodes.Add(node);
			nodesToRemove.Add(node);
		}

		public bool HasFailed(Host host)
		{
			return invalidHosts.Contains(host);
		}

		public void Fail(Host host)
		{
			invalidHosts.Add(host);
		}

		public int InvalidCount
		{
			get { return invalidHosts.Count; }
		}

		public void ClusterInitError()
		{
			StringBuilder sb = new StringBuilder();
			sb.Append("Peers not reachable: ");

			bool comma = false;

			foreach (Host host in invalidHosts)
			{
				if (comma)
				{
					sb.Append(", ");
				}
				else
				{
					comma = true;
				}
				sb.Append(host);
			}
			throw new AerospikeException(sb.ToString());
		}
	}

	public sealed class Peer
	{
		internal String nodeName;
		internal String tlsName;
		internal List<Host> hosts;
		/// <summary>
		/// Pre-translation advertised hosts for view-change detection. Null when unused.
		/// </summary>
		internal List<Host> advertised;
		/// <summary>
		/// Hosts whose host:port changed under the address translator.
		/// </summary>
		internal HashSet<Host> translated;
		internal Node replaceNode;
		/// <summary>
		/// True when useServicesAlternate is set and this peer has no alternate-access-address.
		/// </summary>
		internal bool alternateMissing;
	}

	/// <summary>
	/// Reference equality for node remove sets. <see cref="Node"/> overrides equality by name.
	/// </summary>
	internal sealed class ReferenceEqualityComparer<T> : IEqualityComparer<T>
		where T : class
	{
		internal static readonly ReferenceEqualityComparer<T> Instance = new ReferenceEqualityComparer<T>();

		public bool Equals(T x, T y) => ReferenceEquals(x, y);

		public int GetHashCode(T obj) => RuntimeHelpers.GetHashCode(obj);
	}
}
