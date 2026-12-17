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
using System.Net;
using System.Net.Sockets;
using System.Text;
using static Aerospike.Client.Latency;

namespace Aerospike.Client
{
	/// <summary>
	/// Server node representation.  This class manages server node connections and health status.
	/// </summary>
	public class Node : IDisposable
	{
		public static Version SERVER_VERSION_8_2_1 = new(8, 2, 1, 0);
		public static Version SERVER_VERSION_8_2_0 = new(8, 2, 0, 0);
		public static Version SERVER_VERSION_8_1_2 = new(8, 1, 2, 0);
		public static Version SERVER_VERSION_8_1_1 = new(8, 1, 1, 0);
		public static Version SERVER_VERSION_8_1 = new(8, 1, 0, 0);
		public static Version SERVER_VERSION_PSCAN = new(4, 9, 0, 3);
		public static Version SERVER_VERSION_QUERY_SHOW = new(5, 7, 0, 0);
		public static Version SERVER_VERSION_PQUERY_BATCH_ANY = new(6, 0, 0, 0);

		/// <summary>
		/// Number of partitions for each namespace.
		/// </summary>
		public const int PARTITIONS = 4096;

		public const int HAS_PARTITION_SCAN = (1 << 0);
		public const int HAS_QUERY_SHOW = (1 << 1);
		public const int HAS_BATCH_ANY = (1 << 2);
		public const int HAS_PARTITION_QUERY = (1 << 3);
		public const int HAS_QUERY_OPS_PROJECTION_EXT = (1 << 4);
		public const int HAS_QUERY_ORDER_BY = (1 << 5);
		public const int HAS_VECTOR = (1 << 6);

		private static readonly string[] INFO_PERIODIC = new string[] { "node", "peers-generation", "partition-generation" };
		private static readonly string[] INFO_PERIODIC_REB = new string[] { "node", "peers-generation", "partition-generation", "rebalance-generation" };

		protected internal readonly Cluster cluster;
		private readonly string name;
		protected string hostname; // Optional hostname
		protected internal readonly Host host; // Host with IP address name
		protected internal readonly IPEndPoint address;
		private Connection tendConnection;
		private byte[] sessionToken;
		private DateTime? sessionExpiration;
		internal volatile Dictionary<string, int> racks;
		private volatile NodeMetricsSlot metricsSlot;
		private MetricsNodeDeparture metricsDeparture;
		private int metricsDepartureTransferred;
		private ConnectionMetricsHandle admissionMetrics;
		private readonly object admissionMetricsLock = new();
		private List<(ConnectionMetricsHandle Handle, string Namespace)>
			pendingConnectionMetrics;
		private int admissionState;
		private int wasAdmitted;
		protected bool metricsEnabled;
		private readonly Pool<Connection>[] connectionPools;
		protected uint connectionIter;
		protected internal int connsOpened = 1;
		protected internal int connsClosed;
		private volatile int errorRateCount;
		private volatile int nodeMaxErrorRate;
		private volatile MetricsNodeGeneration metricsGeneration;

		// Always-on counters. They do not depend on the metrics state, the sampler or the command origin.
		// Dispose leaves them readable, because the departure capture reads them after Close().
		private readonly Counter errorCounter = new();
		private readonly Counter timeoutCounter = new();
		private readonly Counter keyBusyCounter = new();
		protected internal int peersGeneration = -1;
		protected internal int partitionGeneration = -1;
		protected internal int rebalanceGeneration = -1;
		protected internal int peersCount;
		private List<Host> advertisedHosts;
		protected internal int referenceCount;
		protected internal int failures;
		/// <summary>Consecutive tend <see cref="Refresh"/> failures; used by FR-48 hostname move.</summary>
		private int failedTends;
		private const int MoveFailedTends = 3;
		/// <summary>Last alternate address tried by <see cref="RefreshAddress"/>.</summary>
		private IPAddress moveAddress;
		/// <summary>How many alternate addresses <see cref="RefreshAddress"/> has tried while failing.</summary>
		private int moveTries;
		protected internal readonly uint features;
		private volatile int performLogin;
		protected internal bool partitionChanged = true;
		protected internal bool rebalanceChanged;
		protected internal volatile bool active = true;
		private bool disposedValue;
		public Version serverVersion;

		/// <summary>
		/// Initialize server node with connection parameters.
		/// </summary>
		/// <param name="cluster">collection of active server nodes</param>
		/// <param name="nv">connection parameters</param>
		public Node(Cluster cluster, NodeValidator nv)
		{
			this.cluster = cluster;
			this.name = nv.name;
			this.hostname = nv.hostname;
			this.host = nv.primaryHost;
			this.address = nv.primaryAddress;
			this.tendConnection = nv.primaryConn;
			this.sessionToken = nv.sessionToken;
			this.sessionExpiration = nv.sessionExpiration;
			this.features = nv.features;
			this.admissionMetrics = nv.connectionMetrics;
			this.rebalanceChanged = cluster.rackAware;
			this.racks = cluster.rackAware ? new Dictionary<string, int>() : null;
			this.errorRateCount = 0;
			this.nodeMaxErrorRate = cluster.maxErrorRate;
			this.serverVersion = nv.serverVersion;
			this.metricsGeneration = cluster.RegisterMetricsNode(this);

			connectionPools = new Pool<Connection>[cluster.connPoolsPerNode];
			int min = cluster.minConnsPerNode / cluster.connPoolsPerNode;
			int remMin = cluster.minConnsPerNode - (min * cluster.connPoolsPerNode);
			int max = cluster.maxConnsPerNode / cluster.connPoolsPerNode;
			int remMax = cluster.maxConnsPerNode - (max * cluster.connPoolsPerNode);

			for (int i = 0; i < connectionPools.Length; i++)
			{
				int minSize = i < remMin ? min + 1 : min;
				int maxSize = i < remMax ? max + 1 : max;

				Pool<Connection> pool = new Pool<Connection>(minSize, maxSize);
				connectionPools[i] = pool;
			}
		}

		~Node()
		{
			// Close connections that slipped through the cracks on race conditions.
			CloseConnections();
		}

		public virtual void CreateMinConnections()
		{
			// Create sync connections.
			foreach (Pool<Connection> pool in connectionPools)
			{
				if (pool.minSize > 0)
				{
					CreateConnections(pool, pool.minSize);
				}
			}
		}

		/// <summary>
		/// Request current status from server node.
		/// </summary>
		public void Refresh(Peers peers)
		{
			if (!active)
			{
				return;
			}

			try
			{
				if (tendConnection.IsClosed())
				{
					ConnectionMetricsHandle connectionMetrics =
						cluster.StartConnectionMetrics(this);
					bool authenticating = false;

					try
					{
						tendConnection = CreateConnection(
							cluster.connectionTimeout,
							null,
							connectionMetrics);

						if (cluster.authEnabled)
						{
							authenticating = true;

							if (ShouldLogin())
							{
								Login();
							}
							else
							{
								byte[] token = sessionToken;

								if (token != null)
								{
									if (!AdminCommand.Authenticate(cluster, tendConnection, token))
									{
										// Authentication failed. Session token probably expired.
										// Login again to get new session token.
										connectionMetrics.FailPhase(
											ConnectionFailurePhase.Auth);
										Login();
									}
								}
							}
							authenticating = false;
						}
						CompleteConnectionMetrics(connectionMetrics, null);
					}
					catch
					{
						connectionMetrics.Fail(authenticating
							? ConnectionFailurePhase.Auth
							: ConnectionFailurePhase.Open);
						throw;
					}
				}
				else
				{
					if (cluster.authEnabled && ShouldLogin())
					{
						try
						{
							Login();
						}
						catch
						{
							cluster.RecordConnectionFailure(
								this,
								ConnectionFailurePhase.Auth,
								false);
							throw;
						}
					}
				}

				string[] commands = cluster.rackAware ? INFO_PERIODIC_REB : INFO_PERIODIC;
				Dictionary<string, string> infoMap = InfoRequest(tendConnection, commands);

				VerifyNodeName(infoMap);
				VerifyPeersGeneration(infoMap, peers);
				VerifyPartitionGeneration(infoMap);

				if (cluster.rackAware)
				{
					VerifyRebalanceGeneration(infoMap);
				}
				peers.refreshCount++;

				// Reload peers, partitions and racks if there were failures on previous tend.
				if (failures > 0)
				{
					peers.genChanged = true;
					partitionChanged = true;
					rebalanceChanged = cluster.rackAware;
				}
				failures = 0;
				failedTends = 0;
				moveAddress = null;
				moveTries = 0;
			}
			catch (Exception e)
			{
				peers.genChanged = true;
				failedTends++;
				RefreshFailed(e);
			}
		}

		private Dictionary<string, string> InfoRequest(Connection conn, params string[] names)
		{
			Info info = new(this, conn, names);
			return info.ParseMultiResponse();
		}
		private bool ShouldLogin()
		{
			return performLogin > 0 || (sessionExpiration.HasValue &&
				DateTime.Compare(DateTime.UtcNow, sessionExpiration.Value) >= 0);
		}

		private void Login()
		{
			if (Log.InfoEnabled())
			{
				Log.Info(cluster.context, "Login to " + this);
			}

			try
			{
				AdminCommand admin = new AdminCommand(ThreadLocalData.GetBuffer(), 0);
				byte[] token;
				admin.Login(cluster, tendConnection, out token, out sessionExpiration);
				Volatile.Write(ref sessionToken, token);
				Interlocked.Exchange(ref performLogin, 0);
			}
			catch (Exception)
			{
				Interlocked.Exchange(ref performLogin, 1);
				throw;
			}
		}

		public void SignalLogin()
		{
			// Only login when sessionToken is supported
			// and login not already been requested.
			if (Interlocked.CompareExchange(ref performLogin, 1, 0) == 0)
			{
				cluster.InterruptTendSleep();
			}
		}

		private void VerifyNodeName(Dictionary<string, string> infoMap)
		{
			// If the node name has changed, remove node from cluster and hope one of the other host
			// aliases is still valid.  Round-robbin DNS may result in a hostname that resolves to a
			// new address.
			string infoName = infoMap["node"];

			if (infoName == null || infoName.Length == 0)
			{
				throw new AerospikeException.Parse("Node name is empty");
			}

			if (!name.Equals(infoName))
			{
				// Set node to inactive immediately.
				active = false;
				throw new AerospikeException("Node name has changed. Old=" + name + " New=" + infoName);
			}
		}

		private void VerifyPeersGeneration(Dictionary<string, string> infoMap, Peers peers)
		{
			string genString = infoMap["peers-generation"];

			if (genString == null || genString.Length == 0)
			{
				throw new AerospikeException.Parse("peers-generation is empty");
			}

			int gen = Convert.ToInt32(genString);

			if (peersGeneration != gen)
			{
				peers.genChanged = true;

				if (peersGeneration > gen)
				{
					if (Log.InfoEnabled())
					{
						Log.Info(cluster.context, "Quick node restart detected: node=" + this + " oldgen=" + peersGeneration + " newgen=" + gen);
					}
					Restart();
				}
			}
		}

		private void Restart()
		{
			try
			{
				// Reset error rate.
				if (cluster.maxErrorRate > 0)
				{
					ResetErrorRate();
				}

				// Login when user authentication is enabled.
				if (cluster.authEnabled)
				{
					try
					{
						Login();
					}
					catch
					{
						cluster.RecordConnectionFailure(
							this,
							ConnectionFailurePhase.Auth,
							false);
						throw;
					}
				}

				// Balance connections.
				BalanceConnections();
			}
			catch (Exception e)
			{
				if (Log.WarnEnabled())
				{
					Log.Warn(cluster.context, "Node restart failed: " + this + ' ' + Util.GetErrorMessage(e));
				}
			}
		}

		private void VerifyPartitionGeneration(Dictionary<string, string> infoMap)
		{
			string genString = infoMap["partition-generation"];

			if (genString == null || genString.Length == 0)
			{
				throw new AerospikeException.Parse("partition-generation is empty");
			}

			int gen = Convert.ToInt32(genString);

			if (partitionGeneration != gen)
			{
				this.partitionChanged = true;
			}
		}

		private void VerifyRebalanceGeneration(Dictionary<string, string> infoMap)
		{
			string genString = infoMap["rebalance-generation"];

			if (genString == null || genString.Length == 0)
			{
				throw new AerospikeException.Parse("rebalance-generation is empty");
			}

			int gen = Convert.ToInt32(genString);

			if (rebalanceGeneration != gen)
			{
				this.rebalanceChanged = true;
			}
		}

		protected internal void RefreshPeers(Peers peers)
		{
			// Do not refresh peers when node connection has already failed during this cluster tend iteration.
			if (failures > 0 || !active)
			{
				return;
			}

			try
			{
				if (Log.DebugEnabled())
				{
					Log.Debug(cluster.context, "Update peers for node " + this);
				}

				PeerParser parser = new(cluster, this, tendConnection, peers.peers);
				peersCount = peers.peers.Count;

				bool peersValidated = true;

				foreach (Peer peer in peers.peers)
				{
					if (cluster.notifyViewChange)
					{
						CompareAdvertised(peers, peer);
					}

					if (FindPeerNode(cluster, peers, peer))
					{
						// Node already exists. Do not even try to connect to hosts.				
						continue;
					}

					if (peer.alternateMissing)
					{
						// UX-4: peer alternate-missing is WARN unless it leaves no usable node.
						if (Log.WarnEnabled())
						{
							Log.Warn(cluster.context,
								new AerospikeException.AlternateAddressMissing(peer.nodeName, null).Message);
						}
						peersValidated = false;
						continue;
					}

					bool nodeValidated = false;
					List<Host> sharedHosts = new List<Host>();
					List<string> sharedOwners = new List<string>();
					List<Host> notTried = new List<Host>();
					bool collided = false;

					// Try each address; skip a shared host:port and continue (FR-46). A socket that
					// already answers as another healthy node stops this peer.
					for (int i = 0; i < peer.hosts.Count; i++)
					{
						Host host = peer.hosts[i];
						string owner = FindSharedOwner(peers, peer, host);

						if (owner != null)
						{
							LogShared(peer, host, owner);
							sharedHosts.Add(host);
							sharedOwners.Add(owner);
							continue;
						}

						if (peers.HasFailed(host))
						{
							continue;
						}

						try
						{
							NodeValidator nv = new NodeValidator();
							nv.ValidateNode(cluster, host);

							owner = FindSocketOwner(peers, peer.nodeName, nv);

							if (owner != null)
							{
								nv.primaryConn.Close();
								sharedHosts.Add(host);
								sharedOwners.Add(owner);
								notTried = peer.hosts.GetRange(i + 1, peer.hosts.Count - (i + 1));
								collided = true;
								break;
							}

							owner = FindKnownName(peers, peer.nodeName, nv);

							if (owner != null)
							{
								nv.primaryConn.Close();
								LogShared(peer, host, owner);
								sharedHosts.Add(host);
								sharedOwners.Add(owner);
								continue;
							}

							if (!peer.nodeName.Equals(nv.name))
							{
								if (Log.WarnEnabled())
								{
									Log.Warn(cluster.context, "Peer node " + peer.nodeName +
										" is different than actual node " + nv.name + " for host " + host);
								}
							}

							Node node = cluster.CreateNode(nv, true);
							node.advertisedHosts = peer.advertised;
							peers.nodes[nv.name] = node;
							nodeValidated = true;

							if (peer.replaceNode != null)
							{
								if (host.name.Equals(peer.replaceNode.hostname) &&
									peer.replaceNode.name.Equals(nv.name))
								{
									peer.replaceNode.LogMove(node);
								}
								else if (Log.InfoEnabled())
								{
									Log.Info("Replace node: " + peer.replaceNode);
								}
								peers.RemoveNode(peer.replaceNode);
							}
							break;
						}
						catch (Exception e)
						{
							peers.Fail(host);

							if (Log.WarnEnabled())
							{
								Log.Warn(cluster.context, "Add node " + host + " failed: " +
									(e is AerospikeException.AlternateAddressMissing
										? e.Message
										: Util.GetErrorMessage(e)));
							}
						}
					}

					if ((collided || (sharedHosts.Count > 0 && sharedHosts.Count == peer.hosts.Count)) &&
						Log.WarnEnabled())
					{
						Log.Warn(cluster.context, new AerospikeException.TranslationCollision(
							peer.nodeName, sharedHosts, sharedOwners, notTried,
							cluster.TranslatorName()).Message);
					}

					if (!nodeValidated)
					{
						peersValidated = false;
					}
				}

				// Only set new peers generation if all referenced peers are added to the cluster.
				if (peersValidated)
				{
					peersGeneration = parser.generation;
				}
				peers.refreshCount++;
			}
			catch (Exception e)
			{
				RefreshFailed(e);
			}
		}

		private void CompareAdvertised(Peers peers, Peer peer)
		{
			if (!cluster.nodesMap.TryGetValue(peer.nodeName, out Node node) || peer.advertised == null)
			{
				return;
			}

			if (node.advertisedHosts != null && !HostListsEqual(node.advertisedHosts, peer.advertised))
			{
				peers.addressChanged = true;
			}

			node.advertisedHosts = peer.advertised;
		}

		private static bool HostListsEqual(List<Host> a, List<Host> b)
		{
			if (a.Count != b.Count)
			{
				return false;
			}

			for (int i = 0; i < a.Count; i++)
			{
				if (!a[i].Equals(b[i]))
				{
					return false;
				}
			}

			return true;
		}

		/// <summary>
		/// Return the name of another node that also has the peer's host, or null.
		/// </summary>
		private string FindSharedOwner(Peers peers, Peer peer, Host host)
		{
			if (!name.Equals(peer.nodeName) && SameAddress(this.host, host))
			{
				return name;
			}

			foreach (Peer candidate in peers.peers)
			{
				if (!candidate.nodeName.Equals(peer.nodeName) &&
					candidate.hosts != null &&
					ContainsAddress(candidate.hosts, host))
				{
					return candidate.nodeName;
				}
			}

			Node node = FindNodeByHost(cluster.nodesMap, peer.nodeName, host);

			if (node == null)
			{
				node = FindNodeByHost(peers.nodes, peer.nodeName, host);
			}

			return node?.name;
		}

		/// <summary>
		/// Return the name of a healthy node other than the peer that is already on the validated
		/// socket, or null.
		/// </summary>
		private string FindSocketOwner(Peers peers, string nodeName, NodeValidator nv)
		{
			if (!name.Equals(nodeName) && address.Equals(nv.primaryAddress))
			{
				return name;
			}

			Node node = FindNodeBySocket(cluster.nodesMap, nodeName, nv);

			if (node == null)
			{
				node = FindNodeBySocket(peers.nodes, nodeName, nv);
			}

			return node?.name;
		}

		/// <summary>
		/// Return the name of a known node other than the peer that the validated host answers as,
		/// or null.
		/// </summary>
		private string FindKnownName(Peers peers, string nodeName, NodeValidator nv)
		{
			if (nodeName.Equals(nv.name))
			{
				return null;
			}

			if (name.Equals(nv.name) ||
				cluster.nodesMap.ContainsKey(nv.name) ||
				peers.nodes.ContainsKey(nv.name) ||
				FindPeer(peers, nv.name))
			{
				return nv.name;
			}

			return null;
		}

		/// <summary>
		/// Log a skipped shared address. INFO when the address is the server's own advertisement;
		/// WARNING when a translator produced it (FR-46).
		/// </summary>
		private void LogShared(Peer peer, Host host, string owner)
		{
			bool translated = peer.translated != null && peer.translated.Contains(host);
			string message = "Skip address " + host.name + ':' + host.port + " of node " + peer.nodeName +
				" because node " + owner + " also has it. Address translator " + cluster.TranslatorName();

			if (translated)
			{
				if (Log.WarnEnabled())
				{
					Log.Warn(cluster.context, message);
				}
			}
			else if (Log.InfoEnabled())
			{
				Log.Info(cluster.context, message);
			}
		}

		private static bool SameAddress(Host h1, Host h2)
		{
			return h1.port == h2.port &&
				string.Equals(h1.name, h2.name, StringComparison.OrdinalIgnoreCase);
		}

		private static bool ContainsAddress(List<Host> hosts, Host host)
		{
			foreach (Host h in hosts)
			{
				if (SameAddress(h, host))
				{
					return true;
				}
			}

			return false;
		}

		private static Node FindNodeBySocket(Dictionary<string, Node> nodes, string nodeName, NodeValidator nv)
		{
			foreach (Node node in nodes.Values)
			{
				if (!node.name.Equals(nodeName) && node.active && node.failures == 0 &&
					node.address.Equals(nv.primaryAddress))
				{
					return node;
				}
			}

			return null;
		}

		private static Node FindValidatedNode(Dictionary<string, Node> nodes, string nodeName, NodeValidator nv)
		{
			foreach (Node node in nodes.Values)
			{
				if (node.name.Equals(nodeName))
				{
					continue;
				}

				if (node.name.Equals(nv.name) ||
					(node.active && node.failures == 0 && node.address.Equals(nv.primaryAddress)))
				{
					return node;
				}
			}

			return null;
		}

		private static bool FindPeer(Peers peers, string nodeName)
		{
			foreach (Peer peer in peers.peers)
			{
				if (peer.nodeName.Equals(nodeName))
				{
					return true;
				}
			}

			return false;
		}

		private static Node FindNodeByHost(Dictionary<string, Node> nodes, string nodeName, Host host)
		{
			foreach (Node node in nodes.Values)
			{
				if (node.active && node.failures == 0 && !node.name.Equals(nodeName) && SameAddress(node.host, host))
				{
					return node;
				}
			}

			return null;
		}

		private static bool FindPeerNode(Cluster cluster, Peers peers, Peer peer)
		{
			// Check global node map for existing cluster.
			if (cluster.nodesMap.TryGetValue(peer.nodeName, out Node node))
			{
				// Node name found
				if (node.failures <= 0 || IPAddress.IsLoopback(node.address.Address))
				{
					// If the node does not have cluster tend errors or is localhost,
					// reject new peer as the IP address does not need to change.
					node.referenceCount++;
					return true;
				}

				// Match peer hosts with the node host.
				foreach (Host h in peer.hosts)
				{
					if (h.port == node.host.port)
					{
						// Check for IP address (node.host.name is an IP address).
						if (h.name.Equals(node.host.name))
						{
							// Main node host is also the same as one of the peer hosts.
							// Peer should not be added.
							node.referenceCount++;
							return true;
						}

						// Peer name might be a hostname. Get peer IP addresses and check with node IP address.
						// When the hostname has several addresses, the node's address may be the one that
						// failed, so let the peer be validated on the other addresses.
						try
						{
							IPAddress[] addresses = Dns.GetHostAddresses(h.name);

							foreach (IPAddress address in addresses)
							{
								if (IPAddress.IsLoopback(address) || (addresses.Length == 1 &&
									(address.Equals(node.address.Address) || h.name.Equals(node.hostname))))
								{
									// Set peer hostname for faster future lookups.
									node.hostname = h.name;
									node.referenceCount++;
									return true;
								}
							}
						}
						catch (Exception)
						{
							if (h.name.Equals(node.hostname))
							{
								node.referenceCount++;
								return true;
							}

							// Peer name is invalid. replaceNode may be set, but that node will
							// not be replaced because NodeValidator will reject it.
							Log.Error("Invalid peer received by cluster tend: " + h.name);
						}
					}
				}

				peer.replaceNode = node;
			}

			// Check local node map for this tend iteration.
			if (peers.nodes.TryGetValue(peer.nodeName, out node))
			{
				node.referenceCount++;
				peer.replaceNode = null;
				return true;
			}
			return false;
		}

		/// <summary>
		/// Replace a node whose refresh failed in consecutive tends with the same node on another
		/// address of its hostname (FR-48). One address is tried per tend, within half the tend interval.
		/// A hostname that now resolves to a single different address supplies a candidate.
		/// </summary>
		protected internal void RefreshAddress(Peers peers)
		{
			if (!cluster.nodesMap.TryGetValue(name, out Node mapped) || !object.ReferenceEquals(mapped, this))
			{
				// Another node with the same name replaced this node (or it was already removed).
				peers.RemoveNode(this);
				return;
			}

			if (failedTends < MoveFailedTends || !active || hostname == null)
			{
				return;
			}

			IPAddress[] addresses;

			try
			{
				addresses = Dns.GetHostAddresses(hostname);
			}
			catch (Exception)
			{
				return;
			}

			IPAddress ia = NextAddress(addresses);

			if (ia == null)
			{
				return;
			}

			moveAddress = ia;
			moveTries++;

			int timeout = cluster.tendInterval / 2;

			if (cluster.connectionTimeout > 0 && cluster.connectionTimeout < timeout)
			{
				timeout = cluster.connectionTimeout;
			}

			Host alias = new Host(hostname, host.tlsName, host.port);

			try
			{
				NodeValidator nv = new NodeValidator();
				nv.ValidateAlias(cluster, alias, ia, timeout);

				if (!name.Equals(nv.name))
				{
					if (Log.DebugEnabled())
					{
						Log.Debug(cluster.context, "Address " + nv.primaryHost + " of " + hostname +
							" is node " + nv.name + ", not node " + name);
					}
					nv.primaryConn.Close();
					return;
				}

				Node colliding = FindValidatedNode(cluster.nodesMap, name, nv) ??
					FindValidatedNode(peers.nodes, name, nv);

				if (colliding != null)
				{
					if (Log.WarnEnabled())
					{
						Log.Warn(cluster.context, new AerospikeException.TranslationCollision(
							name, colliding.name, nv.primaryHost, cluster.TranslatorName()).Message);
					}
					nv.primaryConn.Close();
					return;
				}

				Node node = cluster.CreateNode(nv, true);
				node.advertisedHosts = advertisedHosts;
				peers.nodes[name] = node;
				peers.RemoveNode(this);
				LogMove(node);
			}
			catch (Exception e)
			{
				if (Log.DebugEnabled())
				{
					Log.Debug(cluster.context, "Address " + ia + ' ' + host.port + " failed: " +
						Util.GetErrorMessage(e));
				}
			}
		}

		/// <summary>
		/// Return true if the node's hostname has an address the node has not yet tried to move to
		/// (FR-48).
		/// </summary>
		internal bool HasMoveCandidate()
		{
			if (!active || hostname == null)
			{
				return false;
			}

			IPAddress[] addresses;

			try
			{
				addresses = Dns.GetHostAddresses(hostname);
			}
			catch (Exception)
			{
				return false;
			}

			int count = 0;

			foreach (IPAddress ia in addresses)
			{
				if (!ia.Equals(address.Address))
				{
					count++;
				}
			}

			return moveTries < count;
		}

		/// <summary>
		/// Return the address after the one tried last, skipping the node's current address.
		/// A single different address is eligible (FR-48).
		/// </summary>
		private IPAddress NextAddress(IPAddress[] addresses)
		{
			if (addresses == null || addresses.Length == 0)
			{
				return null;
			}

			int start = 0;

			if (moveAddress != null)
			{
				for (int i = 0; i < addresses.Length; i++)
				{
					if (addresses[i].Equals(moveAddress))
					{
						start = i + 1;
						break;
					}
				}
			}

			for (int i = 0; i < addresses.Length; i++)
			{
				IPAddress ia = addresses[(start + i) % addresses.Length];

				if (!ia.Equals(address.Address))
				{
					return ia;
				}
			}

			return null;
		}

		private void LogMove(Node node)
		{
			if (Log.InfoEnabled())
			{
				Log.Info("Move node " + name + ' ' + hostname + " from " + host + " to " + node.host);
			}
		}

		protected internal void RefreshPartitions(Peers peers)
		{
			// Do not refresh partitions when node connection has already failed during this cluster tend iteration.
			// Also, avoid "split cluster" case where this node thinks it's a 1-node cluster.
			// Unchecked, such a node can dominate the partition map and cause all other
			// nodes to be dropped.
			if (failures > 0 || !active || (peersCount == 0 && peers.refreshCount > 1))
			{
				return;
			}

			try
			{
				if (Log.DebugEnabled())
				{
					Log.Debug(cluster.context, "Update partition map for node " + this);
				}
				PartitionParser parser = new PartitionParser(tendConnection, this, cluster.partitionMap, Node.PARTITIONS);

				if (parser.IsPartitionMapCopied)
				{
					cluster.partitionMap = parser.PartitionMap;
				}
				partitionGeneration = parser.Generation;
			}
			catch (Exception e)
			{
				RefreshFailed(e);
			}
		}

		protected internal void RefreshRacks()
		{
			// Do not refresh racks when node connection has already failed during this cluster tend iteration.
			if (failures > 0 || !active)
			{
				return;
			}

			try
			{
				if (Log.DebugEnabled())
				{
					Log.Debug(cluster.context, "Update racks for node " + this);
				}
				RackParser parser = new(this, tendConnection);

				rebalanceGeneration = parser.Generation;
				racks = parser.Racks;
			}
			catch (Exception e)
			{
				RefreshFailed(e);
			}
		}

		private void RefreshFailed(Exception e)
		{
			failures++;

			if (!tendConnection.IsClosed())
			{
				IncrErrorRate();
				Interlocked.Increment(ref connsClosed);
				cluster.RecordConnectionClosed(this);
				tendConnection.Close();
			}

			// Only log message if cluster is still active.
			if (cluster.tendValid && Log.WarnEnabled())
			{
				Log.Warn(cluster.context, "Node " + this + " refresh failed: " + Util.GetErrorMessage(e));
			}
		}

		private void CreateConnections(Pool<Connection> pool, int count)
		{
			// Create sync connections.
			while (count > 0)
			{
				Connection conn;

				try
				{
					conn = CreateConnection(pool);
				}
				catch (Exception e)
				{
					// Failing to create min connections is not considered fatal.
					// Log failure and return.
					if (Log.DebugEnabled())
					{
						Log.Debug(cluster.context, "Failed to create connection: " + e.Message);
					}
					return;
				}

				if (!pool.Enqueue(conn))
				{
					CloseConnection(conn);
					break;
				}
				count--;
			}
		}

		private Connection CreateConnection(Pool<Connection> pool)
		{
			ConnectionMetricsHandle connectionMetrics =
				cluster.StartConnectionMetrics(this);
			pool.IncrTotal();

			Connection conn;

			try
			{
				conn = CreateConnection(cluster.connectionTimeout, pool, connectionMetrics);
			}
			catch (Exception)
			{
				pool.DecrTotal();
				connectionMetrics.Fail(ConnectionFailurePhase.Open);
				throw;
			}

			byte[] token = sessionToken;

			if (token != null)
			{
				try
				{
					if (!AdminCommand.Authenticate(cluster, conn, token))
					{
						Interlocked.Exchange(ref performLogin, 1);
						throw new AerospikeException("Authentication failed");
					}
				}
				catch (Exception)
				{
					// Socket not authenticated.  Do not put back into pool.
					connectionMetrics.Fail(ConnectionFailurePhase.Auth);
					CloseConnectionOnError(conn);
					throw;
				}
			}
			CompleteConnectionMetrics(connectionMetrics, null);
			return conn;
		}

		/// <summary>
		/// Get a socket connection from connection pool to the server node.
		/// </summary>
		/// <param name="timeoutMillis">connection timeout value in milliseconds if a new connection is created</param>	
		/// <exception cref="AerospikeException">if a connection could not be provided</exception>
		public Connection GetConnection(int timeoutMillis)
		{
			try
			{
				return GetConnection(timeoutMillis, 0);
			}
			catch (Connection.ReadTimeout)
			{
				throw new AerospikeException.Timeout(timeoutMillis, false);
			}
		}

		/// <summary>
		/// Get a socket connection from connection pool to the server node.
		/// </summary>
		/// <param name="timeoutMillis">connection timeout value in milliseconds if a new connection is created</param>
		/// <param name="timeoutDelay"></param>	
		/// <exception cref="AerospikeException">if a connection could not be provided</exception>
		public Connection GetConnection(int timeoutMillis, int timeoutDelay)
		{
			return GetConnection(timeoutMillis, timeoutDelay, null);
		}

		internal Connection GetConnection(
			int timeoutMillis,
			int timeoutDelay,
			string ns)
		{
			uint max = (uint)cluster.connPoolsPerNode;
			uint initialIndex;
			bool backward;

			if (max == 1)
			{
				initialIndex = 0;
				backward = false;
			}
			else
			{
				uint iter = connectionIter++; // not atomic by design
				initialIndex = iter % max;
				backward = true;
			}

			Pool<Connection> pool = connectionPools[initialIndex];
			uint queueIndex = initialIndex;
			Connection conn;

			while (true)
			{
				if (pool.TryDequeue(out conn))
				{
					// Found socket.
					// Verify that socket is active and receive buffer is empty.
					if (cluster.IsConnCurrentTran(conn.LastUsed))
					{
						try
						{
							conn.SetTimeout(timeoutMillis);
							conn.pooled = true;
							conn.received = false;
							return conn;
						}
						catch (Exception e)
						{
							// Set timeout failed. Something is probably wrong with timeout
							// value itself, so don't empty queue retrying.  Just get out.
							CloseConnectionOnError(conn);
							throw new AerospikeException.Connection(e);
						}
					}
					CloseConnection(conn);
				}
				else if (pool.IncrTotal() <= pool.Capacity)
				{
					try
					{
						return CreateAuthenticatedConnection(timeoutMillis, timeoutDelay, pool, ns);
					}
					catch (Exception)
					{
						pool.DecrTotal();
						throw;
					}
				}
				else
				{
					// Socket not found and queue is full.  Try another queue.
					pool.DecrTotal();

					if (backward)
					{
						if (queueIndex > 0)
						{
							queueIndex--;
						}
						else
						{
							queueIndex = initialIndex;

							if (++queueIndex >= max)
							{
								break;
							}
							backward = false;
						}
					}
					else if (++queueIndex >= max)
					{
						break;
					}
					pool = connectionPools[queueIndex];
				}
			}
			cluster.RecordPoolExhausted(this);
			throw new AerospikeException.Connection(ResultCode.NO_MORE_CONNECTIONS,
				"Node " + this + " max connections " + cluster.maxConnsPerNode + " would be exceeded.");
		}

		/// <summary>
		/// Create a new socket without taking one from the pool. Counted in the pool and returned by
		/// <see cref="PutConnection"/>. Used after a stale pooled connection is discarded.
		/// </summary>
		public Connection GetNewConnection(int timeoutMillis, int timeoutDelay)
		{
			return GetNewConnection(timeoutMillis, timeoutDelay, null);
		}

		internal Connection GetNewConnection(int timeoutMillis, int timeoutDelay, string ns)
		{
			foreach (Pool<Connection> pool in connectionPools)
			{
				if (pool.IncrTotal() <= pool.Capacity)
				{
					try
					{
						return CreateAuthenticatedConnection(timeoutMillis, timeoutDelay, pool, ns);
					}
					catch (Exception)
					{
						pool.DecrTotal();
						throw;
					}
				}

				pool.DecrTotal();
			}

			cluster.RecordPoolExhausted(this);
			throw new AerospikeException.Connection(ResultCode.NO_MORE_CONNECTIONS,
				"Node " + this + " max connections " + cluster.maxConnsPerNode + " would be exceeded.");
		}

		private Connection CreateAuthenticatedConnection(
			int timeoutMillis,
			int timeoutDelay,
			Pool<Connection> pool,
			string ns)
		{
			ConnectionMetricsHandle connectionMetrics =
				cluster.StartConnectionMetrics(this);
			Connection conn;

			try
			{
				conn = CreateConnection(timeoutMillis, pool, connectionMetrics);
			}
			catch (Exception)
			{
				connectionMetrics.Fail(ConnectionFailurePhase.Open);
				throw;
			}

			if (cluster.authEnabled)
			{
				byte[] token = SessionToken;

				if (token != null)
				{
					try
					{
						if (!AdminCommand.Authenticate(cluster, conn, token))
						{
							SignalLogin();
							throw new AerospikeException("Authentication failed");
						}
					}
					catch (Connection.ReadTimeout crt)
					{
						if (timeoutDelay > 0)
						{
							// The connection State is always STATE_READ_AUTH_HEADER here which does not reference
							// isSingle, so just pass in true for isSingle in ConnectionRecover.
							ConnectionRecover recover =
								new(
									conn,
									this,
									timeoutDelay,
									crt,
									true,
									cluster.BeginRecoverMetrics(),
									connectionMetrics,
									ns,
									ConnectionFailurePhase.Auth);
							cluster.RecoverConnection(recover);
							conn = null;
						}
						else
						{
							connectionMetrics.Fail(ConnectionFailurePhase.Auth);
							cluster.RecordImmediateTimeout();
							CloseConnection(conn);
						}
						throw;
					}
					catch (SocketException se)
					{
						connectionMetrics.Fail(ConnectionFailurePhase.Auth);
						CloseConnection(conn);
						if (se.SocketErrorCode == SocketError.TimedOut)
						{
							throw new Connection.ReadTimeout(null, 0, 0, (byte)0);
						}
						throw;
					}
					catch (Exception)
					{
						// Socket not authenticated.  Do not put back into pool.
						connectionMetrics.Fail(ConnectionFailurePhase.Auth);
						CloseConnectionOnError(conn);
						throw;
					}
				}
			}

			conn.pooled = false;
			conn.received = false;
			CompleteConnectionMetrics(connectionMetrics, ns);
			return conn;
		}

		private Connection CreateConnection(
			int timeout,
			Pool<Connection> pool,
			ConnectionMetricsHandle connectionMetrics)
		{
			try
			{
				Connection conn;
				using NodeMetricsLease metricsLease = AcquireMetrics();
				NodeMetrics nodeMetrics = metricsLease.Metrics;

				if (cluster.MetricsOperationalEnabled && nodeMetrics != null)
				{
					conn = cluster.UseTls() ?
					new TlsConnection(
						cluster,
						host.tlsName,
						address,
						timeout,
						this,
						pool,
						connectionMetrics) :
					new Connection(address, timeout, this, pool);

				}
				else
				{
					conn = cluster.UseTls() ?
					new TlsConnection(
						cluster,
						host.tlsName,
						address,
						timeout,
						null,
						pool,
						connectionMetrics) :
					new Connection(address, timeout, pool);
				}

				Interlocked.Increment(ref connsOpened);
				return conn;
			}
			catch (Exception)
			{
				IncrErrorRate();
				throw;
			}
		}

		/// <summary>
		/// Put connection back into connection pool.
		/// </summary>
		/// <param name="conn">socket connection</param>
		public void PutConnection(Connection conn)
		{
			PutConnectionInternal(conn);
		}

		internal bool PutConnectionInternal(Connection conn)
		{
			if (active && conn.pool.Enqueue(conn))
			{
				return true;
			}

			CloseConnection(conn);
			return false;
		}

		/// <summary>
		/// Close a pooled connection that failed before any response was read, without counting an
		/// error. Returns false if the connection was newly created or has already read response data.
		/// </summary>
		public bool CloseStaleConnection(Connection conn)
		{
			if (!conn.pooled || conn.received)
			{
				return false;
			}

			conn.pool.DecrTotal();
			Interlocked.Increment(ref connsClosed);
			RecordConnectionClosedIfAdmitted();
			conn.Close();
			return true;
		}

		/// <summary>
		/// Close pooled connection on error.
		/// </summary>
		public void CloseConnectionOnError(Connection conn)
		{
			IncrErrorRate();
			CloseConnection(conn);
		}

		/// <summary>
		/// Close pooled connection.
		/// </summary>
		public void CloseConnection(Connection conn)
		{
			conn.pool.DecrTotal();
			Interlocked.Increment(ref connsClosed);

			RecordConnectionClosedIfAdmitted();
			conn.Close();
		}

		private protected void RecordConnectionClosedIfAdmitted()
		{
			if (Volatile.Read(ref wasAdmitted) != 0)
			{
				cluster.RecordConnectionClosed(this);
			}
		}

		public virtual void BalanceConnections()
		{
			foreach (Pool<Connection> pool in connectionPools)
			{
				int excess = pool.Excess();

				if (excess > 0)
				{
					CloseIdleConnections(pool, excess);
				}
				else if (excess < 0 && ErrorRateWithinLimit())
				{
					CreateConnections(pool, -excess);
				}
			}
		}

		private void CloseIdleConnections(Pool<Connection> pool, int count)
		{
			while (count > 0)
			{
				Connection conn;

				if (!pool.TryDequeueLast(out conn))
				{
					break;
				}

				if (cluster.IsConnCurrentTrim(conn.LastUsed))
				{
					if (!pool.EnqueueLast(conn))
					{
						CloseConnection(conn);
					}
					break;
				}
				CloseConnection(conn);
				count--;
			}
		}

		public ConnectionStats GetConnectionStats()
		{
			int inPool = 0;
			int inUse = 0;

			foreach (Pool<Connection> pool in connectionPools)
			{
				int tmp = pool.Count;
				inPool += tmp;
				tmp = pool.Total - tmp;

				// Timing issues may cause values to go negative. Adjust.
				if (tmp < 0)
				{
					tmp = 0;
				}
				inUse += tmp;
			}

			return new ConnectionStats(inPool, inUse, connsOpened, connsClosed);
		}

		/// <summary>
		/// Move this node to the store of a new metrics session. The caller holds the
		/// cluster metrics lock.
		/// </summary>
		internal void BindMetricsStore(MetricsStore target)
		{
			if (!ReferenceEquals(metricsGeneration.Store, target))
			{
				metricsGeneration = target.RegisterNode(this);
			}
		}

		public void EnableMetrics(MetricsPolicy policy)
		{
			ReplaceMetrics(
				metricsGeneration.Store.CreateNodeMetrics(this, policy));
		}

		internal void ReshapeMetrics(MetricsPolicy policy)
		{
			using NodeMetricsLease lease = AcquireMetrics();
			lease.Metrics?.Reshape(policy);
		}

		public NodeMetrics GetMetrics()
		{
			return metricsSlot?.Metrics;
		}

		public void DisableMetrics()
		{
			ReplaceMetrics(null);
		}

		internal void ReplaceMetrics(NodeMetrics replacement)
		{
			NodeMetricsSlot replacementSlot =
				replacement == null ? null : new NodeMetricsSlot(replacement);
			NodeMetricsSlot previous =
				Interlocked.Exchange(ref metricsSlot, replacementSlot);
			this.metricsEnabled = replacement != null;

			if (previous != null &&
				!ReferenceEquals(previous.Metrics, replacement))
			{
				previous.RetireAndCapture(metrics =>
				{
					metricsGeneration.DetachMetrics(
						metrics,
						metricsGeneration.Store.RuntimeConfig);
					return true;
				});
			}
			if (replacement != null &&
				(previous == null ||
					!ReferenceEquals(previous.Metrics, replacement)))
			{
				metricsGeneration.InstallMetrics(replacement);
			}
		}

		internal NodeMetricsLease AcquireMetrics()
		{
			return metricsSlot?.Acquire() ?? default;
		}

		internal T DetachMetricsAndCapture<T>(Func<NodeMetrics, T> capture)
		{
			NodeMetricsSlot slot =
				Interlocked.Exchange(ref metricsSlot, null);
			metricsEnabled = false;
			return slot == null
				? default
				: slot.RetireAndCapture(metrics =>
				{
					T result = capture(metrics);
					metricsGeneration.DetachMetrics(
						metrics,
						metricsGeneration.Store.RuntimeConfig);
					return result;
				});
		}

		internal MetricsNodeDeparture MetricsDeparture =>
			Volatile.Read(ref metricsDeparture);

		internal bool MetricsWasAdmitted =>
			Volatile.Read(ref wasAdmitted) != 0;

		internal void InstallMetricsDeparture(MetricsNodeDeparture departure)
		{
			Volatile.Write(ref metricsDeparture, departure);
		}

		internal bool TryBeginMetricsDepartureTransfer()
		{
			return Interlocked.CompareExchange(
				ref metricsDepartureTransferred,
				1,
				0) == 0;
		}

		internal bool MetricsDepartureTransferred =>
			Volatile.Read(ref metricsDepartureTransferred) != 0;

		internal void ResetMetricsDepartureTransfer()
		{
			Volatile.Write(ref metricsDepartureTransferred, 0);
		}

		/// <summary>
		/// Add elapsed time in milliseconds to latency buckets corresponding to latency type.
		/// </summary>
		/// <param name="ns">namespace</param>
		/// <param name="type"></param>
		/// <param name="elapsedMs">elapsed time in milliseconds</param>
		public void AddLatency(string ns, LatencyType type, double elapsedMs)
		{
			using NodeMetricsLease lease = AcquireMetrics();
			lease.Metrics?.AddLatency(ns, type, elapsedMs);
		}

		public void IncrErrorRate()
		{
			if (cluster.maxErrorRate > 0)
			{
				Interlocked.Increment(ref errorRateCount);
			}
		}

		public void ResetErrorRate()
		{
			if (errorRateCount <= nodeMaxErrorRate)
			{
				// Double maxErrorRate until cluster maxErrorRate is reached.
				errorRateCount = 0;
				nodeMaxErrorRate = Math.Min(nodeMaxErrorRate * 2, cluster.maxErrorRate);
			}
			else
			{
				// Error rate was breached. Next error rate trigger is half.
				errorRateCount = 0;
				nodeMaxErrorRate = Math.Max(nodeMaxErrorRate / 2, 1);
			}
		}

		public bool ErrorRateWithinLimit()
		{
			return cluster.maxErrorRate <= 0 || errorRateCount <= cluster.maxErrorRate;
		}

		internal int GetErrorRate()
		{
			return errorRateCount;
		}

		public void ValidateErrorCount()
		{
			if (!ErrorRateWithinLimit())
			{
				throw new AerospikeException.Backoff(ResultCode.MAX_ERROR_RATE);
			}
		}

		/// <summary>
		/// Increment command error count. If the error is retryable, multiple errors per
		/// command may occur.
		/// </summary>

		public void AddError(string ns)
		{
			errorCounter.Increment(ns);
		}

		/// <summary>
		/// Increment command timeout count. If the timeout is retryable (ie socketTimeout),
		/// multiple timeouts per command may occur.
		/// </summary>
		public void AddTimeout(string ns)
		{
			timeoutCounter.Increment(ns);
		}

		/// <summary>
		/// Increment the key busy counter.
		/// </summary>
		public void AddKeyBusy(string ns)
		{
			keyBusyCounter.Increment(ns);
		}

		/// <summary>
		/// Return the always-on error, timeout and key busy counts of every namespace that has one.
		/// </summary>
		internal IReadOnlyDictionary<string, MetricsNamespaceFile> GetFileNamespaces()
		{
			HashSet<string> names = new(errorCounter.GetNamespaces(), StringComparer.Ordinal);
			names.UnionWith(timeoutCounter.GetNamespaces());
			names.UnionWith(keyBusyCounter.GetNamespaces());
			Dictionary<string, MetricsNamespaceFile> counts = new(StringComparer.Ordinal);

			foreach (string ns in names)
			{
				counts[ns] = new MetricsNamespaceFile(
					errorCounter.GetCountByNS(ns),
					timeoutCounter.GetCountByNS(ns),
					keyBusyCounter.GetCountByNS(ns));
			}
			return counts;
		}

		/// <summary>
		/// Add to the count of bytes sent to the node.
		/// </summary>
		public void AddBytesOut(string ns, long count)
		{
			using NodeMetricsLease lease = AcquireMetrics();
			lease.Metrics?.BytesOutCounter?.Increment(ns, count);
		}

		/// <summary>
		/// Add to the count of bytes received from the node.
		/// </summary>
		public void AddBytesIn(string ns, long count)
		{
			using NodeMetricsLease lease = AcquireMetrics();
			lease.Metrics?.BytesInCounter?.Increment(ns, count);
		}

		/// <summary>
		/// Return command error count. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetErrorCount()
		{
			return errorCounter.GetTotal();
		}

		/// <summary>
		/// Return command timeout count. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetTimeoutCount()
		{
			return timeoutCounter.GetTotal();
		}

		/// <summary>
		/// Return transaction timeout count for a given namespace. The value is cumulative and not reset per metrics
		/// interval.
		/// </summary>
		public long GetTimeoutCountbyNS(string ns)
		{
			return timeoutCounter.GetCountByNS(ns);
		}

		/// <summary>
		/// Return transaction error count by namespace. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetErrorCountByNS(string ns)
		{
			return errorCounter.GetCountByNS(ns);
		}

		/// <summary>
		/// Return count of total bytes in. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetBytesInTotal()
		{
			using NodeMetricsLease lease = AcquireMetrics();
			Counter counter = lease.Metrics?.BytesInCounter;
			return counter == null ? 0 : counter.GetTotal();
		}

		/// <summary>
		/// Return count of bytes in by namespace. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetBytesInByNS(string ns)
		{
			using NodeMetricsLease lease = AcquireMetrics();
			Counter counter = lease.Metrics?.BytesInCounter;
			return counter == null ? 0 : counter.GetCountByNS(ns);
		}

		/// <summary>
		/// Return count of total bytes out. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetBytesOutTotal()
		{
			using NodeMetricsLease lease = AcquireMetrics();
			Counter counter = lease.Metrics?.BytesOutCounter;
			return counter == null ? 0 : counter.GetTotal();
		}

		/// <summary>
		/// Return count of bytes out by namespace. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetBytesOutByNS(string ns)
		{
			using NodeMetricsLease lease = AcquireMetrics();
			Counter counter = lease.Metrics?.BytesOutCounter;
			return counter == null ? 0 : counter.GetCountByNS(ns);
		}

		/// <summary>
		/// Return key busy count. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetKeyBusyCount()
		{
			return keyBusyCounter.GetTotal();
		}

		/// <summary>
		/// Return key busy error count for a given namespace. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public long GetKeyBusyCountByNS(string ns)
		{
			return keyBusyCounter.GetCountByNS(ns);
		}

		/// <summary>
		/// Return metrics enablement status
		/// </summary>
		public bool AreMetricsEnabled()
		{
			return cluster.MetricsOperationalEnabled;
		}

		/// <summary>
		/// Return if this node has the same rack as the client for the
		/// given namespace.
		/// </summary>
		public bool HasRack(string ns, int rackId)
		{
			// Must copy map reference for copy on write semantics to work.
			Dictionary<string, int> map = this.racks;

			if (map == null)
			{
				return false;
			}

			int r;

			if (!map.TryGetValue(ns, out r))
			{
				return false;
			}

			return r == rackId;
		}

		/// <summary>
		/// Return server node IP address and port.
		/// </summary>
		public Host Host
		{
			get
			{
				return host;
			}
		}

		/// <summary>
		/// Return whether node is currently active.
		/// </summary>
		public bool Active
		{
			get
			{
				return active;
			}
		}

		internal void CompleteAdmissionMetrics()
		{
			if (Interlocked.CompareExchange(ref admissionState, 1, 0) == 0)
			{
				Volatile.Write(ref wasAdmitted, 1);
				admissionMetrics.Complete(this, null);
				CompletePendingConnectionMetrics(true);
			}
		}

		internal void CancelAdmissionMetrics()
		{
			if (Interlocked.CompareExchange(ref admissionState, 2, 0) == 0)
			{
				admissionMetrics.Cancel();
				CompletePendingConnectionMetrics(false);
			}
		}

		internal void CompleteConnectionMetrics(
			ConnectionMetricsHandle handle,
			string ns)
		{
			lock (admissionMetricsLock)
			{
				int state = Volatile.Read(ref admissionState);

				if (state == 0)
				{
					pendingConnectionMetrics ??= [];
					pendingConnectionMetrics.Add((handle, ns));
					return;
				}
				if (state == 1)
				{
					handle.Complete(this, ns);
				}
				else
				{
					handle.Cancel();
				}
			}
		}

		private void CompletePendingConnectionMetrics(bool admitted)
		{
			lock (admissionMetricsLock)
			{
				if (pendingConnectionMetrics == null)
				{
					return;
				}

				foreach ((ConnectionMetricsHandle handle, string ns) in
					pendingConnectionMetrics)
				{
					if (admitted)
					{
						handle.Complete(this, ns);
					}
					else
					{
						handle.Cancel();
					}
				}
				pendingConnectionMetrics = null;
			}
		}

		/// <summary>
		/// Return server node name.
		/// </summary>
		public string Name
		{
			get
			{
				return name;
			}
		}

		public byte[] SessionToken
		{
			get { return Volatile.Read(ref sessionToken); }
		}

		public bool HasQueryShow
		{
			get { return (features & HAS_QUERY_SHOW) != 0; }
		}

		public bool HasBatchAny
		{
			get { return (features & HAS_BATCH_ANY) != 0; }
		}

		public bool HasPartitionQuery
		{
			get { return (features & HAS_PARTITION_QUERY) != 0; }
		}

		/// <summary>
		/// Does this node support extended read operations (CDT, expression, bit, HLL reads) in
		/// query operations projection? Requires server version 8.1.2+.
		/// </summary>
		public bool HasQueryOpsProjectionExt
		{
			get { return (features & HAS_QUERY_OPS_PROJECTION_EXT) != 0; }
		}

		/// <summary>
		/// Does this node support query ORDER BY / Top-K pushdown? Requires server version 8.2.1+.
		/// </summary>
		public bool HasQueryOrderBy
		{
			get { return (features & HAS_QUERY_ORDER_BY) != 0; }
		}

		/// <summary>
		/// Does this node support native vector particle type? Requires server version 8.2.1+.
		/// </summary>
		public bool HasVector
		{
			get { return (features & HAS_VECTOR) != 0; }
		}

		/// <summary>
		/// Return node name, host address and cluster id in string format.
		/// </summary>
		public override sealed string ToString()
		{
			return name + ' ' + host;
		}

		/// <summary>
		/// Get node name hash code.
		/// </summary>
		public override sealed int GetHashCode()
		{
			return name.GetHashCode();
		}

		/// <summary>
		/// Return if node names are equal.
		/// </summary>
		public override sealed bool Equals(object obj)
		{
			Node other = (Node)obj;
			return this.name.Equals(other.name);
		}

		/// <summary>
		/// Close all server node socket connections.
		/// </summary>
		public void Close()
		{
			CloseForDeparture();
			DisposeAfterDeparture();
		}

		internal void CloseForDeparture()
		{
			int previous = Interlocked.Exchange(ref admissionState, 2);

			if (previous == 0)
			{
				admissionMetrics.Cancel();
				CompletePendingConnectionMetrics(false);
			}
			else if (previous == 1)
			{
				Volatile.Write(ref wasAdmitted, 1);
			}
			active = false;
			CloseConnections();
		}

		internal void DisposeAfterDeparture()
		{
			Dispose();
		}

		protected internal virtual void CloseConnections()
		{
			// Close tend connection after making reference copy.
			Connection conn = tendConnection;
			if (conn != null && !conn.IsClosed())
			{
				Interlocked.Increment(ref connsClosed);
				RecordConnectionClosedIfAdmitted();
				conn.Close();
			}

			// Empty connection pools.
			foreach (Pool<Connection> pool in connectionPools)
			{
				//Log.Debug("Close node " + this + " connection pool count " + pool.total);
				while (pool.TryDequeue(out conn))
				{
					pool.DecrTotal();
					Interlocked.Increment(ref connsClosed);
					RecordConnectionClosedIfAdmitted();
					conn.Close();
				}
			}
		}

		/// <summary>
		/// Aerospike cluster which contains this node
		/// </summary>
		public Cluster Cluster
		{
			get
			{
				return cluster;
			}
		}

		/// <summary>
		/// This node's network address
		/// </summary>
		public IPEndPoint NodeAddress
		{
			get
			{
				return address;
			}
		}

		protected virtual void Dispose(bool disposing)
		{
			if (!disposedValue)
			{
				if (disposing)
				{
					NodeMetricsSlot slot =
						Interlocked.Exchange(ref metricsSlot, null);
					metricsEnabled = false;
					slot?.RetireAndCapture(metrics =>
					{
						metricsGeneration.DetachMetrics(
							metrics,
							metricsGeneration.Store.RuntimeConfig);
						return true;
					});
				}

				disposedValue = true;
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
