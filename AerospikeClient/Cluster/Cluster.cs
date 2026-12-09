/* 
 * Copyright 2012-2025 Aerospike, Inc.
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
using Aerospike.Client.Config;
using System.Collections.Concurrent;
using System.Net;
using System.Reflection;
using System.Text;

namespace Aerospike.Client
{
	public class Cluster
	{
		private const double MAX_SOCKET_IDLE_TRIM_DEFAULT_SECS = 55000.0;

		/// <summary>
		/// Minimum tend interval in milliseconds.
		/// </summary>
		private const int TEND_INTERVAL_MIN_MS = 250;

		// Pointer to client
		internal protected readonly AerospikeClient client;

		// Config Data
		private IConfigurationData configData;

		// Expected cluster name.
		protected internal readonly String clusterName;

		// Application identifier. May be null.
		protected internal string appId;

		// Initial host nodes specified by user.
		private volatile Host[] seeds;

		// Map of active nodes in cluster.
		// Only accessed within cluster tend thread.
		protected internal readonly Dictionary<string, Node> nodesMap;

		// Active nodes in cluster.
		private volatile Node[] nodes;

		// Hints for best node for a partition
		protected internal volatile Dictionary<string, Partitions> partitionMap;

		// Source of seed hosts.
		protected internal readonly ISeedCandidateProvider seedCandidateProvider;

		// Advertised address translation.
		protected internal readonly IAddressTranslator addressTranslator;

		// Action when the address translator has no mapping.
		protected internal readonly TranslationMissMode translationOnMiss;

		// Pass-through miss warnings once per node and advertised address when addressTranslator is set.
		private readonly ConcurrentDictionary<string, string> translationMisses;

		/// <summary>
		/// Last validated address per host:port, preferred on the next multi-address connect.
		/// </summary>
		internal readonly ConcurrentDictionary<string, IPAddress> validAddresses =
			new ConcurrentDictionary<string, IPAddress>();

		// Seed candidate refresh manager (FR-41).
		internal readonly SeedCandidateManager seedCandidateManager;

		// Cluster view change counter passed to the address translator.
		private int viewChange;

		// True when the address translator overrides OnClusterViewChanged.
		internal readonly bool notifyViewChange;

		// Address translator close runs once (tend exit, client close, or construction failure).
		private int translatorClosed;

		// TLS connection policy.
		protected internal readonly TlsPolicy tlsPolicy;

		// Log context.
		internal readonly Log.Context context;

		// Authentication mode.
		protected internal readonly AuthMode authMode;

		// User name in UTF-8 encoded bytes.
		protected internal readonly byte[] user;

		// Password in UTF-8 encoded bytes.
		protected internal byte[] password;

		// Password in hashed format in bytes.
		protected internal byte[] passwordHash;

		// Random node index.
		private int nodeIndex;

		// Random partition replica index. 
		internal int replicaIndex;

		// Count of connections in shutdown queue. 
		private int recoverCount;

		// Thread-safe queue of sync connections to be closed.
		private Pool<ConnectionRecover> recoverQueue;

		// Minimum sync connections per node.
		internal readonly int minConnsPerNode;

		// Maximum sync connections per node.
		internal readonly int maxConnsPerNode;

		// Sync connection pools per node. 
		protected internal readonly int connPoolsPerNode;

		// Max errors per node per errorRateWindow.
		internal int maxErrorRate;

		// Number of tend iterations defining window for maxErrorRate.
		internal int errorRateWindow;

		// Initial connection timeout.
		protected internal int connectionTimeout;

		// Login timeout.
		protected internal int loginTimeout;

		// Maximum socket idle to validate connections in commands.
		private double maxSocketIdleMillisTran;

		// Maximum socket idle to trim peak connections to min connections.
		private double maxSocketIdleMillisTrim;

		// Rack ids.
		public int[] rackIds;

		// Count of add node failures in the most recent cluster tend iteration.
		private int invalidNodeCount;

		// Interval in milliseconds between cluster tends.
		internal int tendInterval;

		private bool failIfNotConnected;

		// Cluster tend counter
		private int tendCount;

		// Milliseconds between dynamic configuration check for file modifications.
		private readonly int configInterval;

		// Dynamic configuration path. If not null, dynamic configuration is enabled.
		private readonly string configPath;

		// Tend thread variables.
		private Thread tendThread;
		private CancellationTokenSource cancel;
		private CancellationToken cancelToken;
		internal volatile bool tendValid;

		// Should use "services-alternate" instead of "services" in info request?
		protected internal bool useServicesAlternate;

		// Request server rack ids.
		internal bool rackAware;

		// Is authentication enabled
		public readonly bool authEnabled;

		// Does cluster support query by partition.
		internal bool hasPartitionQuery;

		// Does every node support query ORDER BY / Top-K pushdown.
		internal bool hasQueryOrderBy;

		// Does cluster support native vectors.
		internal bool hasVector;

		public bool MetricsEnabled;
		public MetricsPolicy MetricsPolicy;
		private volatile IMetricsListener metricsListener;
		internal readonly object metricsLock = new();
		private volatile int retryCount;
		private volatile int commandCount;
		private volatile int delayQueueTimeoutCount;

		public Cluster(AerospikeClient client, ClientPolicy policy, string configPath, Host[] hosts)
		{
			// Disable log subscribe requirement to avoid a breaking change in a minor release.
			// TODO: Reintroduce requirement in the next major client release.
			/*
			if (!Log.IsSet())
			{
				throw new AerospikeException("Log.SetCallback() or Log.SetCallbackStandard() must be called." + System.Environment.NewLine +
					"See https://developer.aerospike.com/client/csharp/usage/logging for details.");
			}
			*/

			this.client = client;
			this.configPath = configPath;
			this.clusterName = (policy.clusterName != null) ? policy.clusterName : "";
			this.context = new Log.Context(this.clusterName);

			if (Log.DebugEnabled())
			{
				Log.Debug(context, "Create cluster " + clusterName);
			}

			tlsPolicy = policy.tlsPolicy;
			this.authMode = policy.authMode;

			// Default TLS names when TLS enabled.
			if (tlsPolicy != null)
			{
				DefaultTlsNames(hosts);
			}
			else
			{
				if (authMode == AuthMode.EXTERNAL || authMode == AuthMode.PKI)
				{
					throw new AerospikeException("TLS is required for authentication mode: " + authMode);
				}
			}

			this.seedCandidateProvider = policy.seedCandidateProvider ?? new StaticSeedCandidateProvider(hosts);
			this.addressTranslator = policy.addressTranslator ?? new StaticMapAddressTranslator(policy.ipMap);
			this.notifyViewChange = OverridesViewChange(addressTranslator);
			this.translationOnMiss = policy.translationOnMiss;
			// The default translator is the legacy ipMap, which misses unmapped hosts by design.
			this.translationMisses = policy.addressTranslator != null ?
				new ConcurrentDictionary<string, string>() : null;
			try
			{
				this.seedCandidateManager = new SeedCandidateManager(
					seedCandidateProvider, policy, hosts, SetSeeds, context);
			}
			catch
			{
				CloseTranslator();
				throw;
			}

			try
			{
				this.seedCandidateManager.Start();
				this.seedCandidateManager.AwaitInitialRefresh();

				// seeds are published by the manager; ensure a non-null array for force-single-node.
				if (seeds == null)
				{
					this.seeds = hosts;
				}

				if (policy.authMode == AuthMode.PKI)
				{
					this.authEnabled = true;
					if (!string.IsNullOrEmpty(policy.password))
					{
						throw new AerospikeException(ResultCode.INVALID_CREDENTIAL, "Authentication failed (65): Password authentication is disabled for PKI-only users. Please authenticate using your certificate.");
					}
					this.user = ByteUtil.StringToUtf8(policy.user);
				}
				else if (policy.user != null && policy.user.Length > 0)
				{
					this.authEnabled = true;
					this.user = ByteUtil.StringToUtf8(policy.user);

					// Only store clear text password if external authentication is used.
					if (authMode != AuthMode.INTERNAL)
					{
						this.password = ByteUtil.StringToUtf8(policy.password);
					}

					string pass = policy.password;

					if (pass == null)
					{
						pass = "";
					}

					pass = AdminCommand.HashPassword(pass);
					this.passwordHash = ByteUtil.StringToUtf8(pass);
				}
				else
				{
					this.authEnabled = false;
					this.user = null;
				}

				minConnsPerNode = policy.minConnsPerNode;
				maxConnsPerNode = policy.maxConnsPerNode;

				if (minConnsPerNode > maxConnsPerNode)
				{
					throw new AerospikeException("Invalid connection range: " + minConnsPerNode + " - " + maxConnsPerNode);
				}

				connPoolsPerNode = policy.connPoolsPerNode;
				nodesMap = new Dictionary<string, Node>();
				nodes = new Node[0];
				partitionMap = new Dictionary<string, Partitions>();
				recoverCount = 0;
				recoverQueue = new Pool<ConnectionRecover>(256, 10000);
				cancel = new CancellationTokenSource();
				cancelToken = cancel.Token;

				configInterval = client.configProvider != null ? client.configProvider.Interval : IConfigProvider.DEFAULT_CONFIG_INTERVAL;
			}
			catch
			{
				seedCandidateManager.Close();
				CloseTranslator();
				throw;
			}
		}

		public void StartTendThread(ClientPolicy policy)
		{
			if (policy.forceSingleNode)
			{
				// Communicate with the first seed node only.
				// Do not run cluster tend thread.
				try
				{
					ForceSingleNode();
				}
				catch (Exception)
				{
					Close();
					throw;
				}
			}
			else
			{
				try
				{
					InitTendThread();
				}
				catch (Exception)
				{
					Close();
					throw;
				}
			}
		}

		public void ForceSingleNode()
		{
			// Initialize tendThread, but do not start it.
			tendValid = true;
			tendThread = new Thread(new ThreadStart(this.Run));

			// Validate first seed.
			Host seed = seeds[0];
			NodeValidator nv = new();
			Node node = null;

			try
			{
				node = nv.SeedNode(this, seed, null);
			}
			catch (Exception e)
			{
				throw new AerospikeException("Seed " + seed + " failed: " + e.Message, e);
			}

			node.CreateMinConnections();

			// Add seed node to nodes.
			Dictionary<string, Node> nodesToAdd = new(1);
			nodesToAdd[node.Name] = node;
			AddNodes(nodesToAdd);

			// Initialize partitionMaps.
			Peers peers = new(nodes.Length + 16);
			node.RefreshPartitions(peers);

			// Set partition maps for all namespaces to point to same node.
			foreach (Partitions partitions in partitionMap.Values)
			{
				foreach (Node[] nodeArray in partitions.replicas)
				{
					int max = nodeArray.Length;

					for (int i = 0; i < max; i++)
					{
						nodeArray[i] = node;
					}
				}
			}
		}

		public virtual void InitTendThread()
		{
			// Tend cluster until all nodes identified.
			WaitTillStabilized();

			if (Log.DebugEnabled())
			{
				foreach (Host host in seeds)
				{
					Log.Debug(context, "Add seed " + host);
				}
			}

			// Add other nodes as seeds, if they don't already exist.
			List<Host> seedsToAdd = new List<Host>(nodes.Length);
			foreach (Node node in nodes)
			{
				Host host = node.host;

				if (!FindSeed(host))
				{
					seedsToAdd.Add(host);
				}
			}

			if (seedsToAdd.Count > 0)
			{
				AddSeeds(seedsToAdd.ToArray());
			}

			if (configData != null && configData.dynamicConfig.metrics.enable.HasValue &&
				configData.dynamicConfig.metrics.enable.Value)
			{
				lock (metricsLock)
				{
					EnableMetricsInternal(MetricsPolicy);
				}
			}

			// Run cluster tend thread.
			tendValid = true;
			tendThread = new Thread(new ThreadStart(this.Run));
			tendThread.Name = "tend";
			tendThread.IsBackground = true;
			tendThread.Start();
		}

		private void SetSeeds(Host[] hosts)
		{
			hosts ??= Array.Empty<Host>();

			if (tlsPolicy != null)
			{
				DefaultTlsNames(hosts);
			}

			this.seeds = hosts;
		}

		private void DefaultTlsNames(Host[] hosts)
		{
			bool useClusterName = HasClusterName;

			for (int i = 0; i < hosts.Length; i++)
			{
				Host host = hosts[i];

				if (host.tlsName == null)
				{
					string tlsName = useClusterName ? clusterName : host.name;
					hosts[i] = new Host(host.name, tlsName, host.port);
				}
			}
		}

		/// <summary>
		/// Translate a server advertised address. The advertised TLS name is always kept.
		/// Throw <see cref="AerospikeException.TranslationMiss"/> on a strict miss and
		/// <see cref="TranslatorFailure"/> when the translator throws.
		/// </summary>
		internal Host TranslateAddress(string nodeName, string tlsName, string host, int port)
		{
			Endpoint.SourceList sourceList = useServicesAlternate ?
				Endpoint.SourceList.ALTERNATE : Endpoint.SourceList.STANDARD;

			return Translate(addressTranslator, translationOnMiss,
				new Endpoint(nodeName, tlsName, host, port, sourceList), translationMisses);
		}

		internal static Host Translate(IAddressTranslator translator, Endpoint advertised)
		{
			return Translate(translator, TranslationMissMode.PASS_THROUGH, advertised, null);
		}

		internal static Host Translate(IAddressTranslator translator, TranslationMissMode onMiss, Endpoint advertised)
		{
			return Translate(translator, onMiss, advertised, null);
		}

		/// <summary>
		/// Translate an advertised address. On a pass-through miss, warn once per node and advertised
		/// address when <paramref name="misses"/> is not null.
		/// </summary>
		private static Host Translate(
			IAddressTranslator translator,
			TranslationMissMode onMiss,
			Endpoint advertised,
			ConcurrentDictionary<string, string> misses)
		{
			Host result;

			try
			{
				result = translator.Translate(advertised);
			}
			catch (Exception e)
			{
				throw new TranslatorFailure("Address translator " + SeedCandidateManager.TranslatorName(translator) +
					" failed for " + advertised + ": " + Util.GetErrorMessage(e), e);
			}

			if (result == null || !IsValidPort(result.port))
			{
				if (onMiss == TranslationMissMode.STRICT)
				{
					throw new AerospikeException.TranslationMiss(advertised, SeedCandidateManager.TranslatorName(translator));
				}

				if (misses != null)
				{
					string address = advertised.host + ':' + advertised.port;
					string key = advertised.nodeName ?? "";
					string previous = null;

					misses.AddOrUpdate(key,
						_ =>
						{
							previous = null;
							return address;
						},
						(_, old) =>
						{
							previous = old;
							return address;
						});

					if (!address.Equals(previous) && Log.WarnEnabled())
					{
						Log.Warn("Address translator " + SeedCandidateManager.TranslatorName(translator) +
							" has no mapping for node " + advertised.nodeName + " advertised address " +
							address + " in the " +
							(advertised.sourceList == Endpoint.SourceList.ALTERNATE ? "alternate" : "standard") +
							" list. Connecting to the advertised address because translation.on_miss is pass_through");
					}
				}

				return new Host(advertised.host, advertised.tlsName, advertised.port);
			}

			// FR-40: never rewrite TLS identity.
			if (result.tlsName != advertised.tlsName)
			{
				return new Host(result.name, advertised.tlsName, result.port);
			}

			return result;
		}

		/// <summary>
		/// Return true when <paramref name="port"/> is in the TCP range 1–65535.
		/// </summary>
		internal static bool IsValidPort(int port)
		{
			return port >= 1 && port <= 65535;
		}

		private void CloseTranslator()
		{
			if (Interlocked.CompareExchange(ref translatorClosed, 1, 0) != 0)
			{
				return;
			}

			try
			{
				addressTranslator.Close();
			}
			catch (Exception e)
			{
				if (Log.WarnEnabled())
				{
					Log.Warn(context, "Address translator " + TranslatorName() +
						" close failed: " + Util.GetErrorMessage(e));
				}
			}
		}

		internal string TranslatorName()
		{
			return SeedCandidateManager.TranslatorName(addressTranslator);
		}

		private static bool OverridesViewChange(IAddressTranslator translator)
		{
			InterfaceMapping map = translator.GetType().GetInterfaceMap(typeof(IAddressTranslator));

			for (int i = 0; i < map.InterfaceMethods.Length; i++)
			{
				if (map.InterfaceMethods[i].Name == nameof(IAddressTranslator.OnClusterViewChanged))
				{
					return map.TargetMethods[i].DeclaringType != typeof(IAddressTranslator);
				}
			}

			return false;
		}

		private void ClusterViewChanged()
		{
			viewChange++;

			try
			{
				addressTranslator.OnClusterViewChanged(viewChange);
			}
			catch (Exception e)
			{
				if (Log.WarnEnabled())
				{
					Log.Warn(context, "Address translator " + TranslatorName() +
						" OnClusterViewChanged failed: " + Util.GetErrorMessage(e));
				}
			}
		}

		public void AddSeeds(Host[] hosts)
		{
			// Use copy on write semantics.
			Host[] seedArray = new Host[seeds.Length + hosts.Length];
			int count = 0;

			// Add existing seeds.
			foreach (Host seed in seeds)
			{
				seedArray[count++] = seed;
			}

			// Add new seeds
			foreach (Host host in hosts)
			{
				if (Log.DebugEnabled())
				{
					Log.Debug(context, "Add seed " + host);
				}
				seedArray[count++] = host;
			}

			// Replace nodes with copy.
			seeds = seedArray;
		}

		private bool FindSeed(Host search)
		{
			foreach (Host seed in seeds)
			{
				if (seed.Equals(search))
				{
					return true;
				}
			}
			return false;
		}

		/// <summary>
		/// Tend the cluster until it has stabilized and return control.
		/// This helps avoid initial database request timeout issues when
		/// a large number of threads are initiated at client startup.
		/// </summary>
		private void WaitTillStabilized()
		{
			// Tend now requests partition maps in same iteration as the nodes
			// are added, so there is no need to call tend twice anymore.
			Tend(true);

			if (nodes.Length == 0)
			{
				string message = "Cluster seed(s) failed";

				if (failIfNotConnected)
				{
					throw new AerospikeException(message);
				}
				else
				{
					Log.Warn(context, message);
				}
			}
		}

		public void Run()
		{
			while (tendValid)
			{
				// Tend cluster.
				try
				{
					Tend(false);
				}
				catch (Exception e)
				{
					if (Log.WarnEnabled())
					{
						Log.Warn(context, "Cluster tend failed: " + Util.GetErrorMessage(e));
					}
				}

				if (tendValid)
				{
					// Sleep for tend interval.
					if (cancelToken.WaitHandle.WaitOne(tendInterval))
					{
						// Cancel signal received.
						if (tendValid)
						{
							// Reset cancel token.
							cancel = new CancellationTokenSource();
							cancelToken = cancel.Token;
						}
					}
				}
			}

			seedCandidateManager.Close();
			CloseTranslator();
		}

		/// <summary>
		/// Check health of all nodes in the cluster.
		/// </summary>
		private void Tend(bool isInit)
		{
			// All node additions/deletions are performed in tend thread.
			// Initialize tend iteration node statistics.
			Node[] nodesBefore = nodes;
			Peers peers = new Peers(nodes.Length + 16);

			// Clear node reference counts.
			foreach (Node node in nodes)
			{
				node.referenceCount = 0;
				node.partitionChanged = false;
				node.rebalanceChanged = false;
			}

			// If active nodes don't exist, seed cluster.
			if (nodes.Length == 0)
			{
				seedCandidateManager.RequestUrgentRefresh();
				SeedNode(peers);

				// Abort cluster init if all peers of the seed are not reachable and failIfNotConnected is true.
				if (isInit && failIfNotConnected && nodes.Length == 1 && peers.InvalidCount > 0)
				{
					peers.ClusterInitError();
				}
			}
			else
			{
				// Refresh all known nodes.
				foreach (Node node in nodes)
				{
					node.Refresh(peers);
				}

				foreach (Node node in nodes)
				{
					node.RefreshAddress(peers);
				}

				// Refresh peers when necessary.
				if (peers.genChanged)
				{
					// Refresh peers for all nodes that responded the first time even if only one node's peers changed.
					peers.refreshCount = 0;

					foreach (Node node in nodes)
					{
						node.RefreshPeers(peers);
					}

					// Handle nodes changes determined from refreshes.
					FindNodesToRemove(peers);
				}

				// Remove nodes and add peer nodes in a batch (FR-50: never hold both a node and its
				// replacement in nodes at once).
				bool added = peers.nodes.Count > 0;

				if (peers.nodesToRemove.Count > 0)
				{
					RemoveNodes(peers);
				}
				else if (added)
				{
					AddNodes(peers.nodes);
				}

				if (added)
				{
					RefreshPeers(peers);
				}
			}

			if (notifyViewChange && !isInit && (!object.ReferenceEquals(nodes, nodesBefore) || peers.addressChanged))
			{
				ClusterViewChanged();
			}

			invalidNodeCount += peers.InvalidCount;

			// Refresh partition map when necessary.
			foreach (Node node in nodes)
			{
				if (node.partitionChanged)
				{
					node.RefreshPartitions(peers);
				}

				if (node.rebalanceChanged)
				{
					node.RefreshRacks();
				}
			}

			tendCount++;

			// Periodic seed refresh in tend execution mode (FR-41). Skip on init —
			// Start() already refreshed once.
			if (!isInit)
			{
				seedCandidateManager.Tend(tendCount, tendInterval);
			}

			// Balance connections every 30 tend intervals.
			if (tendCount % 30 == 0)
			{
				foreach (Node node in nodes)
				{
					node.BalanceConnections();
				}
			}

			// Reset connection error window for all nodes every connErrorWindow tend iterations.
			if (maxErrorRate > 0 && tendCount % errorRateWindow == 0)
			{
				foreach (Node node in nodes)
				{
					node.ResetErrorRate();
				}
			}

			// Perform metrics snapshot
			lock (metricsLock)
			{
				if (MetricsEnabled && (tendCount % MetricsPolicy.Interval) == 0)
				{
					metricsListener.OnSnapshot(this);
				}
			}

			// Convert config interval from a millisecond duration to the number of cluster tend
			// iterations.
			int interval = configInterval / tendInterval;

			// Check configuration file for updates.
			if (configPath != null && tendCount % interval == 0)
			{
				try
				{
					LoadConfiguration();
				}
				catch (Exception ex)
				{
					if (Log.WarnEnabled())
					{
						Log.Warn("Dynamic configuration failed: " + ex.Message);
					}
				}
			}

			ProcessRecoverQueue();
		}

		private bool SeedNode(Peers peers)
		{
			// Must copy array reference for copy on write semantics to work.
			Host[] seedArray = seeds;
			Exception[] exceptions = null;
			NodeValidator nv = new NodeValidator();

			for (int i = 0; i < seedArray.Length; i++)
			{
				Host seed = seedArray[i];

				try
				{
					Node node = nv.SeedNode(this, seed, peers);

					if (node != null)
					{
						AddSeedAndPeers(node, peers);
						return true;
					}
				}
				catch (Exception e)
				{
					peers.Fail(seed);

					// Store exception and try next seed.
					if (failIfNotConnected)
					{
						if (exceptions == null)
						{
							exceptions = new Exception[seedArray.Length];
						}
						exceptions[i] = e;
					}

					// FR-44 / UX-4: seed answered but cannot be used — always warn.
					if (IsSeedRejected(e))
					{
						if (Log.WarnEnabled())
						{
							Log.Warn(context, "Seed " + seed + " failed: " + e.Message);
						}
					}
					else if (!failIfNotConnected && Log.WarnEnabled())
					{
						Log.Warn(context, "Seed " + seed + " failed: " + Util.GetErrorMessage(e));
					}
				}
			}

			// No seeds valid. Use fallback node if it exists.
			if (nv.fallback != null)
			{
				// When a fallback is used, peers refreshCount is reset to zero.
				// refreshCount should always be one at this point.
				peers.refreshCount = 1;
				AddSeedAndPeers(nv.fallback, peers);
				return true;
			}

			if (failIfNotConnected)
			{
				// FR-44: raise -25 (or -28) from connect when every seed was rejected.
				if (exceptions != null)
				{
					foreach (Exception ex in exceptions)
					{
						if (IsSeedRejected(ex))
						{
							throw (AerospikeException)ex;
						}
					}
				}

				StringBuilder sb = new StringBuilder(500);
				sb.AppendLine("Failed to connect to host(s): ");

				for (int i = 0; i < seedArray.Length; i++)
				{
					sb.Append(seedArray[i]);
					sb.Append(' ');

					Exception ex = exceptions != null ? exceptions[i] : null;

					if (ex != null)
					{
						sb.AppendLine(ex.Message);
					}
				}
				throw new AerospikeException.Connection(sb.ToString());
			}
			return false;
		}

		/// <summary>
		/// True when the seed answered but cannot be used: strict translation miss (FR-44) or
		/// missing alternate address (UX-4).
		/// </summary>
		private static bool IsSeedRejected(Exception e)
		{
			return e is AerospikeException.TranslationMiss or AerospikeException.AlternateAddressMissing;
		}

		private void AddSeedAndPeers(Node seed, Peers peers)
		{
			seed.CreateMinConnections();
			nodesMap.Clear();

			AddNodes(seed, peers);

			if (peers.nodes.Count > 0)
			{
				RefreshPeers(peers);
			}
		}

		private void RefreshPeers(Peers peers)
		{
			// Iterate until peers have been refreshed and all new peers added.
			while (true)
			{
				// Copy peer node references to array.
				Node[] nodeArray = new Node[peers.nodes.Count];
				int count = 0;

				foreach (Node node in peers.nodes.Values)
				{
					nodeArray[count++] = node;
				}

				// Reset peer nodes.
				peers.nodes.Clear();

				// Refresh peers of peers in order retrieve the node's peersCount
				// which is used in RefreshPartitions(). This call might add even
				// more peers.
				foreach (Node node in nodeArray)
				{
					node.RefreshPeers(peers);
				}

				bool added = peers.nodes.Count > 0;

				if (peers.nodesToRemove.Count > 0)
				{
					RemoveNodes(peers);
				}
				else if (added)
				{
					AddNodes(peers.nodes);
				}

				if (!added)
				{
					break;
				}
			}
		}

		protected internal virtual Node CreateNode(NodeValidator nv, bool createMinConn)
		{
			Node node = new Node(this, nv);

			if (createMinConn)
			{
				node.CreateMinConnections();
			}
			return node;
		}

		private void FindNodesToRemove(Peers peers)
		{
			int refreshCount = peers.refreshCount;

			foreach (Node node in nodes)
			{
				if (!node.Active)
				{
					// Inactive nodes must be removed.
					peers.RemoveNode(node);
					continue;
				}

				if (refreshCount == 0 && node.failures >= 5)
				{
					// All node info requests failed and this node had 5 consecutive failures.
					// Remove node.  If no nodes are left, seeds will be tried in next cluster
					// tend iteration.
					peers.RemoveNode(node);
					continue;
				}

				if (nodes.Length > 1 && refreshCount >= 1 && node.referenceCount == 0)
				{
					// Node is not referenced by other nodes.
					// Check if node responded to info request.
					if (node.failures == 0)
					{
						// Node is alive, but not referenced by other nodes.  Check if mapped.
						if (!FindNodeInPartitionMap(node))
						{
							// Node doesn't have any partitions mapped to it.
							// There is no point in keeping it in the cluster.
							peers.RemoveNode(node);
						}
					}
					else if (!node.HasMoveCandidate())
					{
						// Node not responding and cannot move to another address of its hostname.
						peers.RemoveNode(node);
					}
				}
			}
		}

		private bool FindNodeInPartitionMap(Node filter)
		{
			foreach (Partitions partitions in partitionMap.Values)
			{
				foreach (Node[] nodeArray in partitions.replicas)
				{
					foreach (Node node in nodeArray)
					{
						// Use reference equality for performance.
						if (node == filter)
						{
							return true;
						}
					}
				}
			}
			return false;
		}

		private void AddNodes(Node seed, Peers peers)
		{
			// Add all nodes at once to avoid copying entire array multiple times.		
			// Create temporary nodes array.
			Node[] nodeArray = new Node[peers.nodes.Count + 1];
			int count = 0;

			// Add seed.
			nodeArray[count++] = seed;
			AddNode(seed);

			// Add peers.
			foreach (Node peer in peers.nodes.Values)
			{
				nodeArray[count++] = peer;
				AddNode(peer);
			}
			hasPartitionQuery = Cluster.SupportsPartitionQuery(nodeArray);
			hasQueryOrderBy = Cluster.SupportsQueryOrderBy(nodeArray);
			hasVector = Cluster.SupportsVector(nodeArray);

			// Replace nodes with copy.
			nodes = nodeArray;
		}

		/// <summary>
		/// Add nodes using copy on write semantics.
		/// </summary>
		private void AddNodes(Dictionary<string, Node> nodesToAdd)
		{
			// Add all nodes at once to avoid copying entire array multiple times.		
			// Create temporary nodes array.
			Node[] nodeArray = new Node[nodes.Length + nodesToAdd.Count];
			int count = 0;

			// Add existing nodes.
			foreach (Node node in nodes)
			{
				nodeArray[count++] = node;
			}

			// Add new nodes
			foreach (Node node in nodesToAdd.Values)
			{
				nodeArray[count++] = node;
				AddNode(node);
			}
			hasPartitionQuery = Cluster.SupportsPartitionQuery(nodeArray);
			hasQueryOrderBy = Cluster.SupportsQueryOrderBy(nodeArray);
			hasVector = Cluster.SupportsVector(nodeArray);

			// Replace nodes with copy.
			nodes = nodeArray;
		}

		private void AddNode(Node node)
		{
			if (Log.InfoEnabled())
			{
				Log.Info(context, "Add node " + node);
			}

			nodesMap[node.Name] = node;
		}

		/// <summary>
		/// Remove nodes and add the peer nodes that replace them in the same copy, so the nodes
		/// array never holds a node and its replacement (FR-50).
		/// </summary>
		private void RemoveNodes(Peers peers)
		{
			HashSet<Node> nodesToRemove = peers.nodesToRemove;

			// There is no need to delete nodes from partitionWriteMap because the nodes 
			// have already been set to inactive. Further connection requests will result 
			// in an exception and a different node will be tried.

			// Cleanup node resources.
			foreach (Node node in nodesToRemove)
			{
				// Remove from map unless a replacement node already took its name.
				if (nodesMap.TryGetValue(node.Name, out Node mapped) && object.ReferenceEquals(mapped, node))
				{
					nodesMap.Remove(node.Name);
				}

				lock (metricsLock)
				{
					if (MetricsEnabled)
					{
						// Flush node metrics before removal.
						try
						{
							metricsListener.OnNodeClose(node);
						}
						catch (Exception e)
						{
							Log.Warn("Write metrics failed on " + node + ": " + Util.GetErrorMessage(e));
						}
					}
				}

				if (tendValid)
				{
					node.Close();
				}
				else
				{
					peers.removeNodes.Clear();
					nodesToRemove.Clear();
					return;
				}
			}

			// Remove and add in one copy-on-write so nodes never holds both.
			RemoveNodesCopy(nodesToRemove, peers.nodes);
			peers.removeNodes.Clear();
			nodesToRemove.Clear();
		}

		/// <summary>
		/// Remove nodes and add nodes using copy on write semantics.
		/// </summary>
		private void RemoveNodesCopy(HashSet<Node> nodesToRemove, Dictionary<string, Node> nodesToAdd)
		{
			// Create temporary nodes array.
			// Since nodes are only marked for deletion using node references in the nodes array,
			// and the tend thread is the only thread modifying nodes, we are guaranteed that nodes
			// in nodesToRemove exist.  Therefore, we know the final array size. 
			int expected = nodes.Length - nodesToRemove.Count;
			Node[] nodeArray = new Node[expected + nodesToAdd.Count];
			int count = 0;

			// Add nodes that are not in remove list (reference equality).
			foreach (Node node in nodes)
			{
				if (nodesToRemove.Contains(node))
				{
					if (tendValid && Log.InfoEnabled())
					{
						Log.Info(context, "Remove node " + node);
					}
				}
				else
				{
					nodeArray[count++] = node;
				}
			}

			// Do sanity check to make sure assumptions are correct.
			if (count < expected && Log.WarnEnabled())
			{
				Log.Warn(context, "Node remove mismatch. Expected " + expected + " Received " + count);
			}

			// Add new nodes.
			foreach (Node node in nodesToAdd.Values)
			{
				nodeArray[count++] = node;
				AddNode(node);
			}

			if (count < nodeArray.Length)
			{
				// Resize array.
				Node[] nodeArray2 = new Node[count];
				Array.Copy(nodeArray, 0, nodeArray2, 0, count);
				nodeArray = nodeArray2;
			}

			hasPartitionQuery = Cluster.SupportsPartitionQuery(nodeArray);
			hasQueryOrderBy = Cluster.SupportsQueryOrderBy(nodeArray);
			hasVector = Cluster.SupportsVector(nodeArray);

			// Replace nodes with copy.
			nodes = nodeArray;
		}

		internal bool IsConnCurrentTran(DateTime lastUsed)
		{
			return maxSocketIdleMillisTran == 0.0 || DateTime.UtcNow.Subtract(lastUsed).TotalMilliseconds <= maxSocketIdleMillisTran;
		}

		internal bool IsConnCurrentTrim(DateTime lastUsed)
		{
			return DateTime.UtcNow.Subtract(lastUsed).TotalMilliseconds <= maxSocketIdleMillisTrim;
		}

		internal bool UseTls()
		{
			return tlsPolicy != null && !tlsPolicy.forLoginOnly;
		}

		public void RecoverConnection(ConnectionRecover cs)
		{
			// Many cloud providers encounter performance problems when sockets are
			// closed by the client when the server still has data left to write.
			// The solution is to shutdown the socket and give the server time to
			// respond before closing the socket.
			//
			// Put connection on a queue for later closing.
			if (cs.IsComplete())
			{
				return;
			}

			// Do not let queue get out of control.
			if (Interlocked.Increment(ref recoverCount) < 10000)
			{
				recoverQueue.EnqueueLast(cs);
			}
			else
			{
				Interlocked.Decrement(ref recoverCount);
				cs.Abort();
			}
		}

		private void ProcessRecoverQueue()
		{
			ConnectionRecover last = recoverQueue.PeekLast();

			if (last == default)
			{
				return;
			}

			// Thread local can be used here because this method
			// is only called from the cluster tend thread.
			byte[] buf = ThreadLocalData.GetBuffer();
			ConnectionRecover cs;

			while (recoverQueue.TryDequeueLast(out cs) && cs != default)
			{
				if (cs.Drain(buf))
				{
					Interlocked.Decrement(ref recoverCount);
				}
				else
				{
					recoverQueue.EnqueueLast(cs);
				}

				if (cs == last)
				{
					break;
				}
			}
		}

		private void LoadConfiguration()
		{
			if (client.configProvider == null)
			{
				var provider = YamlConfigProvider.CreateConfigProvider(configPath, client);

				if (provider == null)
				{
					// Failed to read configuration file. Warning was already logged.
					return;
				}

				client.configProvider = provider;
			}
			else
			{
				try
				{
					if (!client.configProvider.LoadConfig())
					{
						return;
					}
				}
				catch (Exception e)
				{
					if (Log.WarnEnabled())
					{
						Log.Warn(e.Message);
					}
					return;
				}
			}

			configData = client.configProvider.ConfigurationData;
			client.MergeDefaultPoliciesWithConfig();

			lock (metricsLock)
			{
				UpdateClusterConfig(false);
				this.MetricsPolicy = MergeMetricsPolicyWithConfig(MetricsPolicy);

				if (MetricsEnabled && MetricsPolicy.restartRequired)
				{
					DisableMetricsInternal();
					EnableMetricsInternal(MetricsPolicy);
					return;
				}

				if (configData != null && configData.HasMetrics())
				{
					if (!MetricsEnabled && configData.dynamicConfig.metrics.enable.Value)
					{
						EnableMetricsInternal(MetricsPolicy);
					}
					else if (MetricsEnabled && !configData.dynamicConfig.metrics.enable.Value)
					{
						DisableMetricsInternal();
					}
				}
			}
		}

		private MetricsPolicy MergeMetricsPolicyWithConfig(MetricsPolicy metricsPolicy)
		{
			metricsPolicy ??= new MetricsPolicy();
			return new MetricsPolicy(metricsPolicy, configData);
		}

		/// <summary>
		/// Enable metrics collection for the cluster.
		/// </summary>
		/// <param name="policy"></param>
		public void EnableMetrics(MetricsPolicy policy)
		{
			if (configData != null)
			{
				if (configData.dynamicConfig.metrics.enable.HasValue)
				{
					if (!configData.dynamicConfig.metrics.enable.Value)
					{
						Log.Error("When a config exists, metrics can not be enabled via EnableMetrics unless they" +
							" are enabled in the config provider.");
						return;
					}
				}
			}

			lock (metricsLock)
			{
				EnableMetricsInternal(policy);
			}
		}

		/// <summary>
		/// Enable metrics for internal use. The metrics lock needs to be obtained before calling this method.
		/// </summary>
		private void EnableMetricsInternal(MetricsPolicy policy)
		{
			MetricsPolicy mergedMp = MergeMetricsPolicyWithConfig(policy);
			IMetricsListener listener = mergedMp.Listener;

			listener ??= new MetricsWriter(mergedMp.ReportDir);

			// In case metrics was enabled before this call, disable the previous metrics listener
			if (MetricsEnabled)
			{
				this.metricsListener.OnDisable(this);
			}

			this.metricsListener = listener;
			this.MetricsPolicy = mergedMp;

			Node[] nodeArray = nodes;

			foreach (Node node in nodeArray)
			{
				node.EnableMetrics(MetricsPolicy);
			}

			metricsListener.OnEnable(this, MetricsPolicy);
			MetricsEnabled = true;
			MetricsPolicy.restartRequired = false;
		}

		public void DisableMetrics()
		{
			if (configData != null)
			{
				if (configData.dynamicConfig.metrics.enable.HasValue)
				{
					if (configData.dynamicConfig.metrics.enable.Value)
					{
						Log.Error("Metrics can not be disabled via DisableMetrics() when they are enabled via config.");
						return;
					}
				}
			}

			lock (metricsLock)
			{
				DisableMetricsInternal();
			}
		}

		/// <summary>
		/// Disable metrics for internal use. The metrics lock needs to be obtained before calling this method.
		/// </summary>
		private void DisableMetricsInternal()
		{
			if (MetricsEnabled)
			{
				MetricsEnabled = false;
				metricsListener?.OnDisable(this);
				foreach (Node node in nodes)
				{
					node.DisableMetrics();
				}
			}
		}

		protected virtual AerospikeClient GetAerospikeClient()
		{
			return client;
		}

		protected virtual void UpdateClientPolicy()
		{
			var client = GetAerospikeClient();
			client.clientPolicy = new ClientPolicy(client.GetClientPolicy(), client.configProvider);
		}

		/// <summary>
		/// Update dynamic configuration values in the cluster. Since appId is used in metrics, 
		/// the metrics lock must be obtained before calling this method.
		/// </summary>
		/// <exception cref="AerospikeException"></exception>
		protected internal void UpdateClusterConfig(bool init)
		{
			UpdateClientPolicy();
			if (init)
			{
				configData = client?.configProvider?.ConfigurationData ?? null; // Needed to turn on metrics at init
			}
			var clientPolicy = client.GetClientPolicy();
			if (clientPolicy.tendInterval < TEND_INTERVAL_MIN_MS)
			{
				throw new AerospikeException("Invalid tendInterval: " + clientPolicy.tendInterval + ". min: " + TEND_INTERVAL_MIN_MS);
			}

			if (configInterval < clientPolicy.tendInterval)
			{
				throw new AerospikeException("Dynamic config interval " + configInterval +
					" ms must be greater than or equal to tend interval " + clientPolicy.tendInterval);
			}

			appId = clientPolicy.AppId;
			connectionTimeout = clientPolicy.timeout;
			errorRateWindow = clientPolicy.errorRateWindow;
			maxErrorRate = clientPolicy.maxErrorRate;
			failIfNotConnected = clientPolicy.failIfNotConnected;
			loginTimeout = clientPolicy.loginTimeout;
			if (clientPolicy.maxSocketIdle < 0)
			{
				throw new AerospikeException("Invalid maxSocketIdle: " + clientPolicy.maxSocketIdle);
			}

			if (clientPolicy.maxSocketIdle == 0)
			{
				maxSocketIdleMillisTran = 0.0;
				maxSocketIdleMillisTrim = MAX_SOCKET_IDLE_TRIM_DEFAULT_SECS;
			}
			else
			{
				maxSocketIdleMillisTran = (double)(clientPolicy.maxSocketIdle * 1000);
				maxSocketIdleMillisTrim = maxSocketIdleMillisTran;
			}
			rackAware = clientPolicy.rackAware;

			if (init || !RackIdsEqual(clientPolicy.rackIds, this.rackIds))
			{
				if (clientPolicy.rackIds != null && clientPolicy.rackIds.Count > 0)
				{
					rackIds = [.. clientPolicy.rackIds];
				}
				else
				{
					rackIds = [clientPolicy.rackId];
				}

				if (init)
				{
					foreach (Node node in nodes)
					{
						if (rackAware && node.racks == null)
						{
							node.racks = [];
						}
						else if (!rackAware && node.racks != null)
						{
							node.racks = null;
						}
					}
				}
			}
			tendInterval = clientPolicy.tendInterval;
			useServicesAlternate = clientPolicy.useServicesAlternate;
		}

		internal static bool RackIdsEqual(List<int> rackIds1, int[] rackIds2)
		{
			if (rackIds1 == null)
			{
				return rackIds2 == null;
			}
			else if (rackIds2 == null)
			{
				return false;
			}

			if (rackIds1.Count != rackIds2.Length)
			{
				return false;
			}

			for (int i = 0; i < rackIds2.Length; i++)
			{
				int r1 = rackIds1[i];
				int r2 = rackIds2[i];

				if (r1 != r2)
				{
					return false;
				}
			}

			return true;
		}

		public ClusterStats GetStats()
		{
			// Must copy array reference for copy on write semantics to work.
			Node[] nodeArray = nodes;
			NodeStats[] nodeStats = new NodeStats[nodeArray.Length];
			int count = 0;

			foreach (Node node in nodeArray)
			{
				nodeStats[count++] = new NodeStats(node);
			}
			return new ClusterStats(this, nodeStats);
		}

		public bool Connected
		{
			get
			{
				// Must copy array reference for copy on write semantics to work.
				Node[] nodeArray = nodes;

				if (nodeArray.Length > 0 && tendValid)
				{
					// Even though nodes exist, they may not be currently responding.  Check further.
					foreach (Node node in nodeArray)
					{
						// Mark connected if any node is active and cluster tend consecutive info request 
						// failures are less than 5.
						if (node.active && node.failures < 5)
						{
							return true;
						}
					}
				}
				return false;
			}
		}

		public bool HasClusterName
		{
			get { return clusterName != null && clusterName.Length > 0; }
		}

		public Node GetRandomNode()
		{
			// Must copy array reference for copy on write semantics to work.
			Node[] nodeArray = nodes;

			for (int i = 0; i < nodeArray.Length; i++)
			{
				// Must handle concurrency with other non-tending threads, so nodeIndex is consistent.
				int index = Math.Abs(nodeIndex % nodeArray.Length);
				Interlocked.Increment(ref nodeIndex);
				Node node = nodeArray[index];

				if (node.Active)
				{
					return node;
				}
			}
			throw new AerospikeException.InvalidNode("Cluster is empty");
		}

		public Node[] Nodes
		{
			get
			{
				// Must copy array reference for copy on write semantics to work.
				Node[] nodeArray = nodes;
				return nodeArray;
			}
		}

		public Node[] ValidateNodes()
		{
			// Must copy array reference for copy on write semantics to work.
			Node[] nodeArray = nodes;

			if (nodeArray.Length == 0)
			{
				throw new AerospikeException(ResultCode.SERVER_NOT_AVAILABLE, "Cluster is empty");
			}
			return nodeArray;
		}

		public Node GetNode(string nodeName)
		{
			Node node = FindNode(nodeName);

			if (node == null)
			{
				throw new AerospikeException.InvalidNode("Invalid node name: " + nodeName);
			}
			return node;
		}

		private Node FindNode(string nodeName)
		{
			// Must copy array reference for copy on write semantics to work.
			Node[] nodeArray = nodes;

			foreach (Node node in nodeArray)
			{
				if (node.Name.Equals(nodeName))
				{
					return node;
				}
			}
			return null;
		}

		public void PrintPartitionMap()
		{
			foreach (KeyValuePair<String, Partitions> entry in partitionMap)
			{
				String ns = entry.Key;
				Partitions partitions = entry.Value;
				Node[][] replicas = partitions.replicas;

				for (int i = 0; i < replicas.Length; i++)
				{
					Node[] nodeArray = replicas[i];
					int max = nodeArray.Length;

					for (int j = 0; j < max; j++)
					{
						Node node = nodeArray[j];

						if (node != null)
						{
							Log.Info(context, ns + ',' + i + ',' + j + ',' + node);
						}
					}
				}
			}
		}

		protected internal void ChangePassword(byte[] user, byte[] password, byte[] passwordHash)
		{
			if (this.user != null && Util.ByteArrayEquals(user, this.user))
			{
				this.passwordHash = passwordHash;

				// Only store clear text password if external authentication is used.
				if (authMode != AuthMode.INTERNAL)
				{
					this.password = password;
				}
			}
		}

		/// <summary>
		/// Set max errors allowed within configurable window for all nodes.
		/// For performance reasons, maxErrorRate is not declared volatile,
		/// so we are relying on cache coherency for other threads to
		/// recognize this change.
		/// </summary>
		public void SetMaxErrorRate(int rate)
		{
			this.maxErrorRate = rate;
		}

		/// <summary>
		/// The number of cluster tend iterations that defines the window for maxErrorRate.
		/// For performance reasons, errorRateWindow is not declared volatile,
		/// so we are relying on cache coherency for other threads to
		/// recognize this change.
		/// </summary>
		public void SetErrorRateWindow(int window)
		{
			this.errorRateWindow = window;
		}

		private static bool SupportsPartitionQuery(Node[] nodes)
		{
			if (nodes.Length == 0)
			{
				return false;
			}

			foreach (Node node in nodes)
			{
				if (!node.HasPartitionQuery)
				{
					return false;
				}
			}
			return true;
		}

		private static bool SupportsQueryOrderBy(Node[] nodes)
		{
			if (nodes.Length == 0)
			{
				return false;
			}

			foreach (Node node in nodes)
			{
				if (!node.HasQueryOrderBy)
				{
					return false;
				}
			}
			return true;
		}

		private static bool SupportsVector(Node[] nodes)
		{
			if (nodes.Length == 0)
			{
				return false;
			}

			foreach (Node node in nodes)
			{
				if (!node.HasVector)
				{
					return false;
				}
			}
			return true;
		}

		/// <summary>
		/// Increment command count when metrics are enabled.
		/// </summary>
		public void AddCommandCount()
		{
			if (MetricsEnabled)
			{
				Interlocked.Increment(ref commandCount);
			}
		}

		/// <summary>
		/// Return command count. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public int GetCommandCount()
		{
			return commandCount;
		}

		/// <summary>
		/// Increment command retry count. There can be multiple retries for a single command.
		/// </summary>
		public void AddRetry()
		{
			Interlocked.Increment(ref retryCount);
		}

		/// <summary>
		/// Add command retry count. There can be multiple retries for a single command.
		/// </summary>
		public void AddRetries(int count)
		{
			Interlocked.Add(ref retryCount, count);
		}

		/// <summary>
		/// Return command retry count. The value is cumulative and not reset per metrics interval.
		/// </summary>
		public int GetRetryCount()
		{
			return retryCount;
		}

		/// <summary>
		/// Increment async delay queue timeout count.
		/// </summary>
		public void AddDelayQueueTimeout()
		{
			Interlocked.Increment(ref delayQueueTimeoutCount);
		}

		/// <summary>
		/// Increment async delay queue timeout count.
		/// </summary>
		public long GetDelayQueueTimeoutCount()
		{
			return delayQueueTimeoutCount;
		}

		/// <summary>
		/// Return connection recoverQueue size. The queue contains connections that have timed out and
		/// need to be drained before returning the connection to a connection pool. The recoverQueue
		/// is only used when <see cref="Policy.TimeoutDelay"/> is true.
		/// <p>
		/// Since recoverQueue is a linked list where the size() calculation is expensive, a separate
		/// counter is used to track recoverQueue.size().
		/// </p>
		/// </summary>
		public int GetRecoverQueueSize()
		{
			return recoverCount;
		}

		/// <summary>
		/// Return count of add node failures in the most recent cluster tend iteration.
		/// </summary>
		public int InvalidNodeCount
		{
			get { return invalidNodeCount; }
		}

		public void InterruptTendSleep()
		{
			// Interrupt tendThread's sleep(), so node refreshes will be performed sooner.
			cancel.Cancel();
		}

		public void Close()
		{
			if (Log.DebugEnabled())
			{
				Log.Debug(context, "Close cluster " + clusterName);
			}

			// The tend thread closes the seed provider and address translator on exit, so close them
			// here only if it never ran. A discovery thread is stopped here, so close waits for its
			// refresh in flight.
			bool tendRunning = tendThread != null && tendThread.IsAlive;

			tendValid = false;
			cancel.Cancel();

			if (!tendRunning || seedCandidateManager.HasRefreshThread)
			{
				seedCandidateManager.Close();
			}

			if (!tendRunning)
			{
				CloseTranslator();
			}

			validAddresses.Clear();

			lock (metricsLock)
			{
				try
				{
					if (MetricsEnabled)
					{
						DisableMetricsInternal();
					}
				}
				catch (Exception e)
				{
					Log.Warn("DisableMetrics failed: " + Util.GetErrorMessage(e));
				}
			}

			// Must copy array reference for copy on write semantics to work.
			Node[] nodeArray = nodes;

			foreach (Node node in nodeArray)
			{
				node.Close();
			}
		}

		/// <summary>
		/// The address translator threw. The address is skipped like a strict miss.
		/// </summary>
		internal sealed class TranslatorFailure : AerospikeException
		{
			internal TranslatorFailure(string message, Exception e)
				: base(message, e)
			{
			}
		}
	}
}
