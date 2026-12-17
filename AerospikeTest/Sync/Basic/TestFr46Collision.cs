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
using Aerospike.Client;

namespace Aerospike.Test
{
	/// <summary>
	/// Server-free U-15 / U-21 coverage for PRD v38 FR-46 and FR-47: skip a shared address and try
	/// the next, stop on a same-socket collision, and report <c>TRANSLATION_COLLISION</c> (-26) only
	/// when the peer has no usable address left.
	/// </summary>
	[TestClass]
	[DoNotParallelize]
	public class TestFr46Collision
	{
		private const string SeedName = "BB9000000000000";
		private const string PeerName = "BB9000000000001";
		private const string OtherName = "BB9000000000002";
		private const string UnknownName = "BB9000000000099";

		private readonly List<string> logs = new List<string>();

		[TestInitialize]
		public void CaptureLogs()
		{
			logs.Clear();
			Log.SetLevel(Log.Level.INFO);
			Log.SetCallback((level, message) =>
			{
				lock (logs)
				{
					logs.Add(level + " " + message);
				}
			});
		}

		[TestCleanup]
		public void RestoreLog()
		{
			Log.SetCallback(null);
		}

		/// <summary>
		/// U-15 (a) / N-18 (a): a peer whose first address is shared with the refreshing node skips it,
		/// joins on its own address, and leaves the known node untouched.
		/// </summary>
		[TestMethod]
		public void SkipSharedAddressJoinsOnNext()
		{
			using (Harness h = new Harness(SeedName))
			using (StubInfoNode peer = new StubInfoNode(PeerName))
			{
				string shared = "127.0.0.1:" + h.Seed.Port;
				string own = "127.0.0.1:" + peer.Port;
				peer.Values["service-clear-std"] = own;
				TendResult result = h.Tend(PeersReply(PeerName, shared, own));

				Assert.IsTrue(result.Peers.nodes.ContainsKey(PeerName), string.Join("; ", Snapshot()));
				Assert.AreEqual(peer.Port, result.Peers.nodes[PeerName].Host.port);
				Assert.AreEqual(h.Seed.Port, result.Seed.Host.port);
				Assert.IsTrue(HasSkip(PeerName, shared, SeedName), string.Join("; ", Snapshot()));
				Assert.AreEqual(0, Collisions().Count, string.Join("; ", Snapshot()));
			}
		}

		/// <summary>
		/// U-15 (b): hostnames that differ only by case are the same address, compared without a DNS
		/// lookup. The shared name is skipped and the peer joins on its own loopback address.
		/// </summary>
		[TestMethod]
		public void CaseInsensitiveSharedHostSkipsWithoutDns()
		{
			using (Harness h = new Harness(SeedName))
			using (StubInfoNode peer = new StubInfoNode(PeerName))
			{
				string own = "127.0.0.1:" + peer.Port;
				peer.Values["service-clear-std"] = own;
				string reply = "1,3000,[" +
					PeerPart(OtherName, "as.example.com:3000") + ',' +
					PeerPart(PeerName, "AS.example.com:3000", own) + ']';

				TendResult result = h.Tend(reply);

				Assert.IsTrue(result.Peers.nodes.ContainsKey(PeerName), string.Join("; ", Snapshot()));
				Assert.IsFalse(result.Peers.nodes.ContainsKey(OtherName));
				Assert.IsTrue(HasSkip(PeerName, "AS.example.com:3000", OtherName), string.Join("; ", Snapshot()));
				Assert.IsFalse(Snapshot().Exists(m =>
					m.Contains("AS.example.com", StringComparison.OrdinalIgnoreCase) &&
					(m.Contains("failed", StringComparison.OrdinalIgnoreCase) ||
						m.Contains("No such host", StringComparison.OrdinalIgnoreCase) ||
						m.Contains("Temporary failure", StringComparison.OrdinalIgnoreCase) ||
						m.Contains("Name or service not known", StringComparison.OrdinalIgnoreCase))));
			}
		}

		/// <summary>
		/// U-15 (c): every address of the peer is shared, so the peer is not created and -26 names
		/// both node ids, the shared host:port, and <c>static-map</c> when no translator is configured.
		/// </summary>
		[TestMethod]
		public void AllSharedAddressesReportStaticMapCollision()
		{
			using (Harness h = new Harness(SeedName))
			{
				string shared = "127.0.0.1:" + h.Seed.Port;
				TendResult result = h.Tend(PeersReply(PeerName, shared));

				Assert.AreEqual(0, result.Peers.nodes.Count, string.Join("; ", Snapshot()));
				List<string> collisions = Collisions(PeerName);
				Assert.AreEqual(1, collisions.Count, string.Join("; ", Snapshot()));
				string message = collisions[0];
				Assert.IsTrue(message.Contains(PeerName), message);
				Assert.IsTrue(message.Contains(SeedName), message);
				Assert.IsTrue(message.Contains(shared), message);
				Assert.IsTrue(message.Contains("static-map"), message);
				Assert.IsTrue(message.StartsWith("WARN ", StringComparison.Ordinal), message);
			}
		}

		/// <summary>
		/// U-15 (d): several shared addresses are listed with the node that owns each one.
		/// </summary>
		[TestMethod]
		public void SeveralSharedAddressesListedWithOwners()
		{
			using (Harness h = new Harness(SeedName))
			{
				string sharedA = "10.0.0.1:3000";
				string sharedB = "10.0.0.2:3000";
				string third = "BB9000000000003";
				string reply = "1,3000,[" +
					PeerPart(OtherName, sharedA) + ',' +
					PeerPart(third, sharedB) + ',' +
					PeerPart(PeerName, sharedA, sharedB) + ']';

				TendResult result = h.Tend(reply);

				Assert.IsFalse(result.Peers.nodes.ContainsKey(PeerName), string.Join("; ", Snapshot()));
				List<string> collisions = Collisions(PeerName);
				Assert.AreEqual(1, collisions.Count, string.Join("; ", Snapshot()));
				string message = collisions[0];
				Assert.IsTrue(message.Contains(sharedA + " is used by " + OtherName), message);
				Assert.IsTrue(message.Contains(sharedB + " is used by " + third), message);
			}
		}

		/// <summary>
		/// U-15 (e) / U-21 (b) / N-18 (c): an address written differently from another node's host that
		/// reaches the same socket collides; remaining addresses are not tried.
		/// </summary>
		[TestMethod]
		public void SameSocketStopsPeerAndListsNotTried()
		{
			using (Harness h = new Harness(SeedName))
			using (StubInfoNode peer = new StubInfoNode(PeerName))
			{
				string listener = "localhost:" + h.Seed.Port;
				string own = "127.0.0.1:" + peer.Port;
				peer.Values["service-clear-std"] = own;
				TendResult result = h.Tend(PeersReply(PeerName, listener, own));

				Assert.IsFalse(result.Peers.nodes.ContainsKey(PeerName), string.Join("; ", Snapshot()));
				Assert.AreEqual(0, peer.Commands().Count, "own address was tried: " + string.Join(",", peer.Commands()));
				List<string> collisions = Collisions(PeerName);
				Assert.AreEqual(1, collisions.Count, string.Join("; ", Snapshot()));
				string message = collisions[0];
				Assert.IsTrue(message.Contains("Not tried: " + own), message);
				Assert.IsTrue(message.Contains(SeedName), message);
				Assert.IsTrue(message.Contains(PeerName), message);
			}
		}

		/// <summary>
		/// U-15 (f): an unshared address that fails to connect is a connection failure, not -26; the
		/// skipped shared address is still logged.
		/// </summary>
		[TestMethod]
		public void UnsharedConnectFailureIsNotCollision()
		{
			int closedPort = FreePort();
			using (Harness h = new Harness(SeedName))
			{
				string shared = "127.0.0.1:" + h.Seed.Port;
				string dead = "127.0.0.1:" + closedPort;
				TendResult result = h.Tend(PeersReply(PeerName, shared, dead));

				Assert.AreEqual(0, result.Peers.nodes.Count, string.Join("; ", Snapshot()));
				Assert.AreEqual(0, Collisions().Count, string.Join("; ", Snapshot()));
				Assert.IsTrue(HasSkip(PeerName, shared, SeedName), string.Join("; ", Snapshot()));
				// Host.ToString() is "name port", matching the Add-node failure line.
				Assert.IsTrue(Snapshot().Exists(m =>
					m.Contains("Add node 127.0.0.1 " + closedPort + " failed", StringComparison.Ordinal)),
					string.Join("; ", Snapshot()));
			}
		}

		/// <summary>
		/// U-21 (a): an address that answers as the refreshing node on another socket is skipped and
		/// the peer joins on its own address.
		/// </summary>
		[TestMethod]
		public void KnownRefreshingNameOnOtherSocketIsSkipped()
		{
			AssertKnownNameSkipped(SeedName, addToCluster: false, listAsPeer: false);
		}

		/// <summary>
		/// U-21 (a): an address that answers as a live cluster node on another socket is skipped.
		/// </summary>
		[TestMethod]
		public void KnownClusterNameOnOtherSocketIsSkipped()
		{
			AssertKnownNameSkipped(OtherName, addToCluster: true, listAsPeer: false);
		}

		/// <summary>
		/// U-21 (a): an address that answers as a newcomer validated earlier in the same tend is skipped.
		/// </summary>
		[TestMethod]
		public void KnownNewcomerNameOnOtherSocketIsSkipped()
		{
			using (Harness h = new Harness(SeedName))
			using (StubInfoNode newcomer = new StubInfoNode(OtherName))
			using (StubInfoNode alias = new StubInfoNode(OtherName))
			using (StubInfoNode peer = new StubInfoNode(PeerName))
			{
				string newcomerAddr = "127.0.0.1:" + newcomer.Port;
				string aliasAddr = "127.0.0.1:" + alias.Port;
				string own = "127.0.0.1:" + peer.Port;
				newcomer.Values["service-clear-std"] = newcomerAddr;
				alias.Values["service-clear-std"] = aliasAddr;
				peer.Values["service-clear-std"] = own;

				string reply = "1,3000,[" +
					PeerPart(OtherName, newcomerAddr) + ',' +
					PeerPart(PeerName, aliasAddr, own) + ']';
				TendResult result = h.Tend(reply);

				Assert.IsTrue(result.Peers.nodes.ContainsKey(OtherName), string.Join("; ", Snapshot()));
				Assert.IsTrue(result.Peers.nodes.ContainsKey(PeerName), string.Join("; ", Snapshot()));
				Assert.AreEqual(newcomer.Port, result.Peers.nodes[OtherName].Host.port);
				Assert.AreEqual(peer.Port, result.Peers.nodes[PeerName].Host.port);
				Assert.IsTrue(HasSkip(PeerName, aliasAddr, OtherName), string.Join("; ", Snapshot()));
				Assert.AreEqual(0, Collisions(PeerName).Count, string.Join("; ", Snapshot()));
			}
		}

		/// <summary>
		/// U-21 (a): an address that answers as another peer listed in the same peers reply is skipped.
		/// </summary>
		[TestMethod]
		public void KnownListedPeerNameOnOtherSocketIsSkipped()
		{
			AssertKnownNameSkipped(OtherName, addToCluster: false, listAsPeer: true);
		}

		/// <summary>
		/// U-21 (c): an address that answers as an unknown node keeps the existing path and creates that
		/// node under the answered name.
		/// </summary>
		[TestMethod]
		public void UnknownNameCreatesAnsweredNode()
		{
			using (Harness h = new Harness(SeedName))
			using (StubInfoNode unknown = new StubInfoNode(UnknownName))
			{
				string addr = "127.0.0.1:" + unknown.Port;
				unknown.Values["service-clear-std"] = addr;
				TendResult result = h.Tend(PeersReply(PeerName, addr));

				Assert.IsTrue(result.Peers.nodes.ContainsKey(UnknownName), string.Join("; ", Snapshot()));
				Assert.IsFalse(result.Peers.nodes.ContainsKey(PeerName));
				Assert.AreEqual(0, Collisions().Count, string.Join("; ", Snapshot()));
			}
		}

		/// <summary>
		/// U-15: a translator-produced shared address is skipped at WARN; an untranslated shared address
		/// is skipped at INFO.
		/// </summary>
		[TestMethod]
		public void SkipLogLevelDependsOnTranslation()
		{
			using (Harness h = new Harness(SeedName, PassThroughAddressTranslator.Instance))
			using (StubInfoNode peer = new StubInfoNode(PeerName))
			{
				string shared = "127.0.0.1:" + h.Seed.Port;
				string own = "127.0.0.1:" + peer.Port;
				peer.Values["service-clear-std"] = own;
				h.Tend(PeersReply(PeerName, shared, own));
				Assert.IsTrue(Snapshot().Exists(m =>
					m.StartsWith("INFO ", StringComparison.Ordinal) &&
					m.Contains("Skip address " + shared, StringComparison.Ordinal)),
					string.Join("; ", Snapshot()));
			}

			logs.Clear();

			using (StubInfoNode seed = new StubInfoNode(SeedName))
			using (StubInfoNode peer = new StubInfoNode(PeerName))
			{
				int seedPort = seed.Port;
				string service = "127.0.0.1:" + seedPort;
				string own = "127.0.0.1:" + peer.Port;
				seed.Values["service-clear-std"] = service;
				seed.Values["service-clear-alt"] = service;
				peer.Values["service-clear-std"] = own;

				ClientPolicy policy = new ClientPolicy
				{
					failIfNotConnected = false,
					addressTranslator = new PortMapAddressTranslator(new Dictionary<string, string>
					{
						["10.255.0.1:" + seedPort] = service,
						["10.255.0.2:" + peer.Port] = own
					})
				};
				string reply = PeersReply(PeerName, "10.255.0.1:" + seedPort, "10.255.0.2:" + peer.Port);
				seed.Values["peers-clear-std"] = reply;
				seed.Values["peers-clear-alt"] = reply;

				using (AerospikeClient client = new AerospikeClient(policy, new Host("127.0.0.1", 1)))
				{
					NodeValidator nv = new NodeValidator();
					nv.ValidateNode(client.Cluster, new Host("127.0.0.1", seedPort));
					PeersNode seedNode = new PeersNode(client.Cluster, nv);

					try
					{
						seedNode.Tend(new Peers(1));
					}
					finally
					{
						seedNode.Close();
					}
				}

				Assert.IsTrue(Snapshot().Exists(m =>
					m.StartsWith("WARN ", StringComparison.Ordinal) &&
					m.Contains("Skip address 127.0.0.1:" + seedPort, StringComparison.Ordinal)),
					string.Join("; ", Snapshot()));
			}
		}

		private void AssertKnownNameSkipped(string knownName, bool addToCluster, bool listAsPeer)
		{
			using (Harness h = new Harness(SeedName))
			using (StubInfoNode known = knownName.Equals(SeedName) ? null : new StubInfoNode(knownName))
			using (StubInfoNode alias = new StubInfoNode(knownName))
			using (StubInfoNode peer = new StubInfoNode(PeerName))
			{
				string aliasAddr = "127.0.0.1:" + alias.Port;
				string own = "127.0.0.1:" + peer.Port;
				alias.Values["service-clear-std"] = aliasAddr;
				peer.Values["service-clear-std"] = own;

				if (known != null)
				{
					string knownAddr = "127.0.0.1:" + known.Port;
					known.Values["service-clear-std"] = knownAddr;

					if (addToCluster)
					{
						NodeValidator knv = new NodeValidator();
						knv.ValidateNode(h.Client.Cluster, new Host("127.0.0.1", known.Port));
						Node knownNode = h.Client.Cluster.CreateNode(knv, false);
						h.Client.Cluster.nodesMap[knownNode.Name] = knownNode;
					}
				}

				List<string> parts = new List<string>();

				if (listAsPeer)
				{
					parts.Add(PeerPart(knownName, "10.255.9.9:3000"));
				}

				parts.Add(PeerPart(PeerName, aliasAddr, own));
				TendResult result = h.Tend("1,3000,[" + string.Join(",", parts) + "]");

				Assert.IsTrue(result.Peers.nodes.ContainsKey(PeerName), string.Join("; ", Snapshot()));
				Assert.AreEqual(peer.Port, result.Peers.nodes[PeerName].Host.port);
				Assert.IsTrue(HasSkip(PeerName, aliasAddr, knownName), string.Join("; ", Snapshot()));
				Assert.AreEqual(0, Collisions().Count, string.Join("; ", Snapshot()));
			}
		}

		private bool HasSkip(string peer, string address, string owner)
		{
			string needle = "Skip address " + address + " of node " + peer + " because node " + owner + " also has it";
			return Snapshot().Exists(m => m.Contains(needle, StringComparison.Ordinal));
		}

		private List<string> Collisions(string nodeName = null)
		{
			return Snapshot().FindAll(m =>
				m.Contains("with no address of its own", StringComparison.Ordinal) &&
				(nodeName == null || m.Contains("left node " + nodeName, StringComparison.Ordinal)));
		}

		private List<string> Snapshot()
		{
			lock (logs)
			{
				return new List<string>(logs);
			}
		}

		private static string PeersReply(string nodeName, params string[] hosts)
		{
			return "1,3000,[" + PeerPart(nodeName, hosts) + ']';
		}

		private static string PeerPart(string nodeName, params string[] hosts)
		{
			return '[' + nodeName + ",,[" + string.Join(",", hosts) + "]]";
		}

		private static int FreePort()
		{
			TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			int port = ((IPEndPoint)listener.LocalEndpoint).Port;
			listener.Stop();
			return port;
		}

		private sealed class TendResult
		{
			internal TendResult(PeersNode seed, Peers peers)
			{
				Seed = seed;
				Peers = peers;
			}

			internal PeersNode Seed { get; }
			internal Peers Peers { get; }
		}

		/// <summary>
		/// Seed node that exposes <see cref="Node.RefreshPeers"/> for the collision harness.
		/// </summary>
		private sealed class PeersNode : Node
		{
			internal PeersNode(Cluster cluster, NodeValidator nv)
				: base(cluster, nv)
			{
			}

			internal void Tend(Peers peers)
			{
				RefreshPeers(peers);
			}
		}

		private sealed class Harness : IDisposable
		{
			internal Harness(string seedName, IAddressTranslator translator = null)
			{
				Seed = new StubInfoNode(seedName);
				string service = "127.0.0.1:" + Seed.Port;
				Seed.Values["service-clear-std"] = service;
				Seed.Values["service-clear-alt"] = service;
				Policy = new ClientPolicy
				{
					failIfNotConnected = false,
					timeout = 500,
					addressTranslator = translator
				};
				Client = new AerospikeClient(Policy, new Host("127.0.0.1", 1));
				NodeValidator nv = new NodeValidator();
				nv.ValidateNode(Client.Cluster, new Host("127.0.0.1", Seed.Port));
				SeedNode = new PeersNode(Client.Cluster, nv);
			}

			internal StubInfoNode Seed { get; }
			internal ClientPolicy Policy { get; }
			internal AerospikeClient Client { get; }
			internal PeersNode SeedNode { get; }

			internal TendResult Tend(string peersReply)
			{
				Seed.Values["peers-clear-std"] = peersReply;
				Seed.Values["peers-clear-alt"] = peersReply;
				Peers peers = new Peers(8);
				SeedNode.Tend(peers);
				return new TendResult(SeedNode, peers);
			}

			public void Dispose()
			{
				SeedNode.Close();
				Client.Close();
				Seed.Dispose();
			}
		}
	}
}
