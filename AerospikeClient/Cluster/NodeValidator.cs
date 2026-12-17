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
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Aerospike.Client
{
	public sealed class NodeValidator
	{
		/// <summary>
		/// Default / maximum peer stagger and seed fallback when connect timeout is unset
		/// (FR-49 / RFC 8305).
		/// </summary>
		internal const int StaggerDelayMs = 250;

		/// <summary>
		/// Minimum stagger between successive multi-address connects (FR-49).
		/// </summary>
		internal const int MinStaggerDelayMs = 100;

		/// <summary>
		/// FR-49 seed stagger: <c>max(100, connectTimeout / n)</c> when
		/// <paramref name="connectTimeoutMs"/> is greater than 0; otherwise <c>250</c>.
		/// <paramref name="addressCount"/> is the number of addresses for the seed host.
		/// </summary>
		internal static int SeedStaggerDelay(int connectTimeoutMs, int addressCount)
		{
			if (addressCount <= 1)
			{
				return 0;
			}

			if (connectTimeoutMs <= 0)
			{
				return StaggerDelayMs;
			}

			int scaled = connectTimeoutMs / addressCount;
			return scaled < MinStaggerDelayMs ? MinStaggerDelayMs : scaled;
		}

		/// <summary>
		/// FR-49 peer stagger: <c>min(250, max(100, budget / n))</c> where budget is
		/// <c>min(connectTimeout, tendInterval)</c> when <paramref name="connectTimeoutMs"/> is
		/// greater than 0, otherwise <paramref name="tendIntervalMs"/>.
		/// <paramref name="addressCount"/> is the number of addresses for the peer host.
		/// </summary>
		internal static int PeerStaggerDelay(int connectTimeoutMs, int tendIntervalMs, int addressCount)
		{
			if (addressCount <= 1)
			{
				return 0;
			}

			int budget = connectTimeoutMs > 0
				? Math.Min(connectTimeoutMs, tendIntervalMs)
				: tendIntervalMs;
			int scaled = budget / addressCount;

			if (scaled < MinStaggerDelayMs)
			{
				scaled = MinStaggerDelayMs;
			}

			if (scaled > StaggerDelayMs)
			{
				scaled = StaggerDelayMs;
			}

			return scaled;
		}

		internal Node fallback;
		internal string name;
		internal string hostname;
		internal Host primaryHost;
		internal IPEndPoint primaryAddress;
		internal Connection primaryConn;
		internal byte[] sessionToken;
		internal DateTime? sessionExpiration;
		internal uint features;
		internal Version serverVersion;
		internal ConnectionOpen connectionMetrics;

		/// <summary>
		/// Return first valid node referenced by seed host aliases. In most cases, aliases
		/// reference a single node.  If round robin DNS configuration is used, the seed host
		/// may have several addresses that reference different nodes in the cluster.
		/// </summary>
		public Node SeedNode(Cluster cluster, Host host, Peers peers)
		{
			name = null;
			hostname = null;
			primaryHost = null;
			primaryAddress = null;
			primaryConn = null;
			sessionToken = null;
			sessionExpiration = null;
			features = 0;
			connectionMetrics = null;

			IPAddress[] addresses = Connection.GetHostAddresses(host.name, cluster.connectionTimeout);
			List<IPAddress> remaining = new List<IPAddress>(addresses);
			int timeout = ConnectTimeout(cluster);
			int seedStagger = SeedStaggerDelay(cluster.connectionTimeout, addresses.Length);
			Exception exception = null;

			// FR-49: stagger multi-address seed connects; each attempt gets the full connect timeout,
			// with no overall seed cap. Validate on the TCP connection that completed.
			while (remaining.Count > 0)
			{
				Socket connected = null;
				long connectStart = 0;
				IPAddress address;

				if (addresses.Length > 1)
				{
					if (!TryConnectFirst(cluster, host, remaining, timeout, seedStagger, 0, out address, out connected,
						out connectStart))
					{
						break;
					}
				}
				else
				{
					address = TakeFirst(remaining);
				}

				try
				{
					ValidateAddress(cluster, address, host.tlsName, host.port, true, 0, connected, connectStart);
					connected = null;
					SetHostname(host, address);

					Node node = cluster.CreateNode(this, false);

					if (ValidatePeers(peers, node))
					{
						return node;
					}
				}
				catch (Exception e)
				{
					// Log exception and continue to next alias.
					if (Log.DebugEnabled())
					{
						Log.Debug(cluster.context, "Address " + address + ' ' + host.port + " failed: " + Util.GetErrorMessage(e));
					}

					if (exception == null)
					{
						exception = e;
					}
				}
				finally
				{
					connected?.Dispose();
				}
			}

			// Fallback signifies node exists, but is suspect.
			// Return null so other seeds can be tried.
			if (fallback != null)
			{
				return null;
			}

			if (exception != null)
			{
				throw exception;
			}

			throw new AerospikeException.Connection("No connection to " + host + " completed for " +
				addresses.Length + " addresses with connect timeout " + timeout + "ms");
		}

		private static IPAddress TakeFirst(List<IPAddress> addresses)
		{
			IPAddress address = addresses[0];
			addresses.RemoveAt(0);
			return address;
		}

		private static int ConnectTimeout(Cluster cluster)
		{
			return cluster.connectionTimeout > 0 ? cluster.connectionTimeout : cluster.tendInterval;
		}

		private bool ValidatePeers(Peers peers, Node node)
		{
			if (peers == null)
			{
				return true;
			}

			try
			{
				peers.refreshCount = 0;
				node.RefreshPeers(peers);
			}
			catch (Exception)
			{
				node.Close();
				throw;
			}

			if (node.peersCount == 0)
			{
				// Node is suspect because multiple seeds are used and node does not have any peers.
				if (fallback == null)
				{
					fallback = node;
				}
				else
				{
					node.Close();
				}
				return false;
			}

			// Node is valid. Drop fallback if it exists.
			if (fallback != null)
			{
				if (Log.InfoEnabled())
				{
					Log.Info(node.cluster.context, "Skip orphan node: " + fallback);
				}
				fallback.Close();
				fallback = null;
			}
			return true;
		}

		/// <summary>
		/// Verify that a host alias references a valid node. When the host resolves to several
		/// addresses, connects are started one at a time, the last validated address first, then in
		/// DNS order (FR-49). Each connect gets the full connect timeout; the tend interval bounds
		/// the whole attempt so one host cannot hold the tend longer than that.
		/// </summary>
		public void ValidateNode(Cluster cluster, Host host)
		{
			IPAddress[] addresses = Connection.GetHostAddresses(host.name, cluster.connectionTimeout);
			int timeout = ConnectTimeout(cluster);
			long deadline = Stopwatch.GetTimestamp() +
				(long)(cluster.tendInterval * (Stopwatch.Frequency / 1000.0));
			Exception exception = null;

			if (addresses.Length == 1)
			{
				ValidateAddress(cluster, addresses[0], host.tlsName, host.port, false,
					RemainingTimeoutMs(deadline, timeout), null);
				SetHostname(host, addresses[0]);
				cluster.validAddresses[host.name + ':' + host.port] = addresses[0];
				return;
			}

			cluster.validAddresses.TryGetValue(host.name + ':' + host.port, out IPAddress preferred);
			List<IPAddress> remaining = new List<IPAddress>(addresses.Length);

			if (preferred != null)
			{
				foreach (IPAddress address in addresses)
				{
					if (address.Equals(preferred))
					{
						remaining.Add(address);
						break;
					}
				}
			}

			foreach (IPAddress address in addresses)
			{
				if (!address.Equals(preferred))
				{
					remaining.Add(address);
				}
			}

			int peerStagger = PeerStaggerDelay(cluster.connectionTimeout, cluster.tendInterval,
				addresses.Length);

			while (true)
			{
				if (!TryConnectFirst(cluster, host, remaining, timeout, peerStagger, deadline,
					out IPAddress address, out Socket connected, out long connectStart))
				{
					break;
				}

				try
				{
					ValidateAddress(cluster, address, host.tlsName, host.port, false,
						RemainingTimeoutMs(deadline, timeout), connected, connectStart);
					connected = null;
					SetHostname(host, address);
					cluster.validAddresses[host.name + ':' + host.port] = address;
					return;
				}
				catch (Exception e)
				{
					if (Log.DebugEnabled())
					{
						Log.Debug(cluster.context, "Address " + address + ' ' + host.port + " failed: " +
							Util.GetErrorMessage(e));
					}

					if (exception == null)
					{
						exception = e;
					}
				}
				finally
				{
					connected?.Dispose();
				}
			}

			if (exception != null)
			{
				throw exception;
			}

			throw new AerospikeException.Connection("No connection to " + host + " completed for " +
				addresses.Length + " addresses with connect timeout " + timeout +
				"ms within tend interval " + cluster.tendInterval + "ms");
		}

		/// <summary>
		/// Milliseconds left for peer login/info before <paramref name="deadlineTicks"/>, capped by
		/// <paramref name="connectTimeoutMs"/> when that is set. Returns 1 when the deadline has
		/// already passed so validation fails quickly instead of using a full connect timeout.
		/// </summary>
		private static int RemainingTimeoutMs(long deadlineTicks, int connectTimeoutMs)
		{
			long remaining = (deadlineTicks - Stopwatch.GetTimestamp()) * 1000 / Stopwatch.Frequency;

			if (remaining <= 0)
			{
				return 1;
			}

			int ms = remaining > int.MaxValue ? int.MaxValue : (int)remaining;

			if (connectTimeoutMs > 0 && ms > connectTimeoutMs)
			{
				return connectTimeoutMs;
			}

			return ms;
		}

		/// <summary>
		/// Stagger TCP connects across <paramref name="addresses"/> (FR-49) and return the first that
		/// completed within <paramref name="boundMs"/>, preferred first then DNS order. Used by unit
		/// tests; production multi-address validation uses <see cref="ValidateNode(Cluster, Host)"/>.
		/// </summary>
		internal static IPAddress[] ConnectAll(int boundMs, int port, IPAddress preferred, IPAddress[] addresses)
		{
			List<IPAddress> remaining = new List<IPAddress>(addresses.Length);

			if (preferred != null)
			{
				foreach (IPAddress address in addresses)
				{
					if (address.Equals(preferred))
					{
						remaining.Add(address);
						break;
					}
				}
			}

			foreach (IPAddress address in addresses)
			{
				if (!address.Equals(preferred))
				{
					remaining.Add(address);
				}
			}

			long deadline = Stopwatch.GetTimestamp() +
				(long)(boundMs * (Stopwatch.Frequency / 1000.0));
			Host host = new Host("connect-all", port);
			// Test helper: treat bound as both connect timeout and tend interval (peer formula).
			int staggerMs = PeerStaggerDelay(boundMs, boundMs, addresses.Length);

			// One staggered race: return the first address that connects. Remaining in-flight
			// connects are closed by TryConnectFirst; the test helper closes the winner.
			if (!TryConnectFirst(host, remaining, boundMs, staggerMs, deadline,
				out IPAddress winner, out Socket socket, out _))
			{
				throw new AerospikeException.Connection("No connection to port " + port + " completed for " +
					addresses.Length + " addresses within " + boundMs + "ms");
			}

			socket.Dispose();
			return new[] { winner };
		}

		/// <summary>
		/// Return true when a connect completes; <paramref name="connected"/> is the address and
		/// <paramref name="socket"/> is the open TCP connection to validate on. Connects are started
		/// one at a time with an FR-49 stagger of <paramref name="staggerMs"/>; each gets up to
		/// <paramref name="connectTimeoutMs"/>, cut short by <paramref name="deadlineTicks"/> when
		/// non-zero. The returned address and addresses whose connect failed are removed from
		/// <paramref name="addresses"/>. Callers own <paramref name="socket"/> and must dispose or
		/// hand it to address validation.
		/// </summary>
		internal static bool TryConnectFirst(
			Host host,
			List<IPAddress> addresses,
			int connectTimeoutMs,
			int staggerMs,
			long deadlineTicks,
			out IPAddress connected,
			out Socket socket,
			out long connectStart)
		{
			return TryConnectFirst(null, host, addresses, connectTimeoutMs, staggerMs, deadlineTicks,
				out connected, out socket, out connectStart);
		}

		/// <summary>
		/// Same as above. When <paramref name="cluster"/> is set, each connect that fails, faults or
		/// exceeds its timeout counts as a connection-open failure in the connection metrics.
		/// Connects that are disposed because a winner already exists are not counted.
		/// </summary>
		internal static bool TryConnectFirst(
			Cluster cluster,
			Host host,
			List<IPAddress> addresses,
			int connectTimeoutMs,
			int staggerMs,
			long deadlineTicks,
			out IPAddress connected,
			out Socket socket,
			out long connectStart)
		{
			connected = null;
			socket = null;
			connectStart = 0;
			IMetricsClock clock = cluster?.MetricsClock ?? SystemMetricsClock.Instance;
			int next = 0;
			List<(IPAddress Address, Socket Socket, Task Task, long Expire, long Start)> pending =
				new List<(IPAddress, Socket, Task, long, long)>();
			long nextStart = Stopwatch.GetTimestamp();
			long staggerTicks = (long)(staggerMs * (Stopwatch.Frequency / 1000.0));
			long connectLimitTicks = (long)(connectTimeoutMs * (Stopwatch.Frequency / 1000.0));

			try
			{
				while (connected == null)
				{
					long now = Stopwatch.GetTimestamp();
					bool open = deadlineTicks == 0 || now - deadlineTicks < 0;

					// Drop attempts that exceeded their per-connect timeout.
					for (int i = pending.Count - 1; i >= 0; i--)
					{
						(IPAddress Address, Socket Socket, Task Task, long Expire, long Start) item = pending[i];

						if (item.Task.IsCompleted || now - item.Expire < 0)
						{
							continue;
						}

						if (Log.DebugEnabled())
						{
							Log.Debug("Address " + item.Address + ' ' + host.port +
								" failed: connect timed out");
						}

						try
						{
							item.Socket.Dispose();
						}
						catch
						{
						}

						pending.RemoveAt(i);
						RecordConnectFailure(cluster);
						int index = addresses.IndexOf(item.Address);

						if (index >= 0)
						{
							addresses.RemoveAt(index);

							if (index < next)
							{
								next--;
							}
						}

						nextStart = now;
					}

					if (open && next < addresses.Count && now - nextStart >= 0)
					{
						IPAddress address = addresses[next];
						long end = now + connectLimitTicks;

						if (deadlineTicks != 0 && end - deadlineTicks > 0)
						{
							end = deadlineTicks;
						}

						long start = clock.GetTimestamp();
						int state = StartConnect(pending, address, host.port, end, start, out Socket immediate);

						if (state == 0) // CONNECTED immediately
						{
							connected = address;
							socket = immediate;
							connectStart = start;
							break;
						}

						if (state == 1) // PENDING
						{
							next++;
							nextStart = now + staggerTicks;
						}
						else // FAILED
						{
							RecordConnectFailure(cluster);
							addresses.RemoveAt(next);
							nextStart = now;
						}
						continue;
					}

					bool more = open && next < addresses.Count &&
						(deadlineTicks == 0 || nextStart - deadlineTicks < 0);

					if (pending.Count == 0 && !more)
					{
						break;
					}

					int waitMs;

					if (more && (pending.Count == 0 || nextStart - EarliestExpire(pending) < 0))
					{
						waitMs = (int)Math.Max(1,
							(nextStart - now) / (Stopwatch.Frequency / 1000.0));
					}
					else if (pending.Count > 0)
					{
						waitMs = (int)Math.Max(1,
							(EarliestExpire(pending) - now) / (Stopwatch.Frequency / 1000.0));
					}
					else if (deadlineTicks != 0)
					{
						waitMs = (int)Math.Max(1,
							(deadlineTicks - now) / (Stopwatch.Frequency / 1000.0));
					}
					else
					{
						break;
					}

					List<Task> running = new List<Task>(pending.Count);

					foreach ((IPAddress Address, Socket Socket, Task Task, long Expire, long Start) item in pending)
					{
						if (!item.Task.IsCompleted)
						{
							running.Add(item.Task);
						}
					}

					if (running.Count > 0)
					{
						try
						{
							Task.WhenAny(running).Wait(waitMs);
						}
						catch
						{
						}
					}
					else
					{
						Thread.Sleep(Math.Min(waitMs, 5));
					}

					for (int i = pending.Count - 1; i >= 0; i--)
					{
						(IPAddress Address, Socket Socket, Task Task, long Expire, long Start) item = pending[i];

						if (!item.Task.IsCompleted)
						{
							continue;
						}

						pending.RemoveAt(i);

						if (item.Task.Status == TaskStatus.RanToCompletion)
						{
							if (connected == null)
							{
								connected = item.Address;
								socket = item.Socket;
								connectStart = item.Start;
							}
							else
							{
								try
								{
									item.Socket.Dispose();
								}
								catch
								{
								}
							}
						}
						else
						{
							try
							{
								item.Socket.Dispose();
							}
							catch
							{
							}

							RecordConnectFailure(cluster);

							if (Log.DebugEnabled() && item.Task.IsFaulted)
							{
								Log.Debug("Address " + item.Address + ' ' + host.port + " failed: " +
									Util.GetErrorMessage(item.Task.Exception.GetBaseException()));
							}

							int index = addresses.IndexOf(item.Address);

							if (index >= 0)
							{
								addresses.RemoveAt(index);

								if (index < next)
								{
									next--;
								}
							}

							nextStart = Stopwatch.GetTimestamp();
						}
					}
				}
			}
			finally
			{
				foreach ((IPAddress Address, Socket Socket, Task Task, long Expire, long Start) item in pending)
				{
					try
					{
						item.Socket.Dispose();
					}
					catch
					{
					}
				}
			}

			if (connected != null)
			{
				addresses.Remove(connected);
				return true;
			}

			return false;
		}

		private static void RecordConnectFailure(Cluster cluster)
		{
			cluster?.StartConnectionMetrics()?.Fail(ConnectionFailurePhase.Open);
		}

		private static long EarliestExpire(List<(IPAddress Address, Socket Socket, Task Task, long Expire, long Start)> pending)
		{
			long earliest = long.MaxValue;

			foreach ((IPAddress Address, Socket Socket, Task Task, long Expire, long Start) item in pending)
			{
				if (item.Expire < earliest)
				{
					earliest = item.Expire;
				}
			}

			return earliest;
		}

		/// <summary>
		/// 0 = connected immediately (<paramref name="connectedSocket"/> set), 1 = pending, 2 = failed.
		/// </summary>
		private static int StartConnect(
			List<(IPAddress Address, Socket Socket, Task Task, long Expire, long Start)> pending,
			IPAddress address,
			int port,
			long expireTicks,
			long startTimestamp,
			out Socket connectedSocket)
		{
			connectedSocket = null;
			Socket socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);

			try
			{
				socket.NoDelay = true;
				Task task = ConnectSocketAsync(socket, new IPEndPoint(address, port));

				if (task.IsCompleted)
				{
					if (task.Status == TaskStatus.RanToCompletion)
					{
						connectedSocket = socket;
						return 0;
					}

					try
					{
						socket.Dispose();
					}
					catch
					{
					}

					if (Log.DebugEnabled() && task.IsFaulted)
					{
						Log.Debug("Address " + address + ' ' + port + " failed: " +
							Util.GetErrorMessage(task.Exception.GetBaseException()));
					}

					return 2;
				}

				pending.Add((address, socket, task, expireTicks, startTimestamp));
				return 1;
			}
			catch (Exception e)
			{
				try
				{
					socket.Dispose();
				}
				catch
				{
				}

				if (Log.DebugEnabled())
				{
					Log.Debug("Address " + address + ' ' + port + " failed: " + Util.GetErrorMessage(e));
				}

				return 2;
			}
		}

		private static async Task ConnectSocketAsync(Socket socket, IPEndPoint endpoint)
		{
			await socket.ConnectAsync(endpoint).ConfigureAwait(false);
		}

		/// <summary>
		/// Verify that one address of a host references a valid node.
		/// </summary>
		internal void ValidateAlias(Cluster cluster, Host host, IPAddress address)
		{
			ValidateAlias(cluster, host, address, 0);
		}

		/// <summary>
		/// Verify that one address of a host references a valid node. Connect, login and info
		/// end within <paramref name="timeoutMs"/> when greater than 0; otherwise the cluster
		/// connect timeout is used (FR-48).
		/// </summary>
		internal void ValidateAlias(Cluster cluster, Host host, IPAddress address, int timeoutMs)
		{
			ValidateAddress(cluster, address, host.tlsName, host.port, false, timeoutMs, null);
			SetHostname(host, address);
		}

		private void SetHostname(Host host, IPAddress address)
		{
			hostname = (IsHostname(host.name) && address.Equals(primaryAddress.Address)) ? host.name : null;
		}

		private static bool IsHostname(string name)
		{
			if (name.IndexOf(':') >= 0)
			{
				return false;
			}

			foreach (char c in name)
			{
				if (c != '.' && !char.IsDigit(c))
				{
					return true;
				}
			}

			return false;
		}

		private static string BuildUserAgentCommand(Cluster cluster)
		{
			string appId = cluster.appId;

			if (string.IsNullOrEmpty(appId))
			{
				if (cluster.user?.Length > 0)
				{
					appId = ByteUtil.Utf8ToString(cluster.user, 0, cluster.user.Length);
				}
				else
				{
					appId = "not-set";
				}
			}

			Version clientVersion = new(cluster.client.clientVersion);
			string agentValue = $"1,csharp-{clientVersion},{appId}";
			string b64 = Convert.ToBase64String(ByteUtil.StringToUtf8(agentValue));
			return "user-agent-set:value=" + b64;
		}

		internal void ValidateAddress(
			Cluster cluster,
			IPAddress address,
			string tlsName,
			int port,
			bool detectLoadBalancer,
			int timeoutMs,
			Socket connected,
			long connectStart = 0)
		{
			int timeout = timeoutMs > 0 ? timeoutMs : cluster.connectionTimeout;
			// FR-44: with on_miss strict, a seed must have a translation for its own address.
			bool strictSeed = detectLoadBalancer &&
				cluster.translationOnMiss == TranslationMissMode.STRICT;
			IPEndPoint socketAddress = new IPEndPoint(address, port);
			ConnectionOpen openingMetrics = cluster.StartConnectionMetrics(null, connectStart);
			connectionMetrics = null;
			Connection conn = null;
			bool authenticating = false;
			bool semanticValidation = false;

			try
			{
				// FR-49: reuse the staggered-connect winner when present; otherwise open a new socket.
				if (connected != null)
				{
					conn = (cluster.tlsPolicy != null) ?
						new TlsConnection(cluster, tlsName, connected, timeout, null, openingMetrics) :
						new Connection(connected, timeout, null);
				}
				else
				{
					conn = (cluster.tlsPolicy != null) ?
						new TlsConnection(
							cluster,
							tlsName,
							socketAddress,
							timeout,
							null,
							null,
							openingMetrics) :
						new Connection(socketAddress, timeout, null);
				}

				if (cluster.authEnabled)
				{
					// Login
					authenticating = true;
					AdminCommand admin = new AdminCommand(ThreadLocalData.GetBuffer(), 0);
					admin.Login(cluster, conn, out sessionToken, out sessionExpiration);
					authenticating = false;

					if (cluster.tlsPolicy != null && cluster.tlsPolicy.forLoginOnly)
					{
						// Switch to using non-TLS socket.
						SwitchClear sc =
							new SwitchClear(cluster, conn, tlsName, sessionToken, openingMetrics);
						conn.Close();
						address = sc.clearAddress;
						socketAddress = sc.clearSocketAddress;
						conn = sc.clearConn;

						// Disable load balancer detection since non-TLS address has already
						// been retrieved and translated via service info command.
						detectLoadBalancer = false;
						strictSeed = false;
					}
				}

				List<string> commands = new(5)
				{
					"node",
					"partition-generation",
					"build"
				};

				bool hasClusterName = cluster.HasClusterName;

				if (hasClusterName)
				{
					commands.Add("cluster-name");
				}

				string addressCommand = null;

				if (detectLoadBalancer)
				{
					if (IPAddress.IsLoopback(address))
					{
						// Disable load balancer detection for localhost.
						detectLoadBalancer = false;
					}
				}

				if (detectLoadBalancer || cluster.useServicesAlternate || strictSeed)
				{
					// Seed may be load balancer with changing address. Determine real address.
					// The alternate address list must also contain the node itself.
					// A strict seed must also have a translation for its own address.
					addressCommand = (cluster.tlsPolicy != null) ?
						cluster.useServicesAlternate ? "service-tls-alt" : "service-tls-std" :
						cluster.useServicesAlternate ? "service-clear-alt" : "service-clear-std";

					commands.Add(addressCommand);
				}

				// Issue commands.
				Dictionary<string, string> map = Info.Request(conn, commands);
				semanticValidation = true;

				// Node returned results.
				this.primaryHost = new Host(address.ToString(), tlsName, port);
				this.primaryAddress = socketAddress;
				this.primaryConn = conn;

				ValidateNode(map);
				ValidatePartitionGeneration(map);
				SetServerBuildVersion(map);

				bool sendUserAgent = serverVersion >= Node.SERVER_VERSION_8_1;
				if (sendUserAgent)
				{
					semanticValidation = false;
					Info.Request(conn, BuildUserAgentCommand(cluster));
					semanticValidation = true;
				}

				SetFeatures(serverVersion);

				if (hasClusterName)
				{
					ValidateClusterName(cluster, map);
				}

				if (cluster.useServicesAlternate)
				{
					ValidateAlternateAddress(map, addressCommand);
				}

				if (detectLoadBalancer)
				{
					SetAddress(cluster, map, addressCommand, tlsName);
				}
				else if (strictSeed)
				{
					if (map.TryGetValue(addressCommand, out string result) &&
						!string.IsNullOrEmpty(result))
					{
						TranslateHosts(cluster, this.name, tlsName, Host.ParseServiceHosts(result));
					}
				}

				if (connectionMetrics == null)
				{
					connectionMetrics = openingMetrics;
				}
			}
			catch (Exception)
			{
				if (authenticating)
				{
					openingMetrics?.Fail(ConnectionFailurePhase.Auth);
				}
				else if (semanticValidation)
				{
					// The transport/authenticated connection succeeded. Rejecting
					// topology or server metadata is not an opening failure.
					openingMetrics?.Cancel();
				}
				else
				{
					openingMetrics?.Fail(ConnectionFailurePhase.Open);
				}
				conn?.Close();
				throw;
			}
		}

		private void ValidateNode(Dictionary<string, string> map)
		{
			if (!map.TryGetValue("node", out this.name))
			{
				throw new AerospikeException.InvalidNode("Node name is null");
			}
		}

		private void ValidatePartitionGeneration(Dictionary<string, string> map)
		{
			string genString;
			int gen;

			if (!map.TryGetValue("partition-generation", out genString))
			{
				throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost + " did not return partition-generation");
			}

			try
			{
				gen = Convert.ToInt32(genString);
			}
			catch (Exception)
			{
				throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost + " returned invalid partition-generation: " + genString);
			}

			if (gen == -1)
			{
				throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost + " is not yet fully initialized");
			}
		}

		private void SetServerBuildVersion(Dictionary<string, string> map)
		{
			try
			{
				string versionString = map["build"];
				versionString = versionString.Split("-")[0];
				Version parsed = new(versionString);
				// Normalize to 4 components to ensure consistent comparisons.
				// Use Math.Max(0, ...) to handle versions with fewer than 4 components.
				this.serverVersion = new Version(
					parsed.Major,
					parsed.Minor,
					Math.Max(0, parsed.Build),
					Math.Max(0, parsed.Revision));
			}
			catch (Exception)
			{
				// Unexpected exception. Use defaults.
			}
		}

		private void SetFeatures(Version serverVersion)
		{
			if (serverVersion >= Node.SERVER_VERSION_PSCAN)
			{
				features |= Node.HAS_PARTITION_SCAN;
			}
			else
			{
				// This client requires partition scan support. Partition scans were first
				// supported in server version 4.9. Do not allow any server node into the
				// cluster that is running server version < 4.9.
				if ((this.features & Node.HAS_PARTITION_SCAN) == 0)
				{
					throw new AerospikeException("Node " + this.name + ' ' + this.primaryHost +
						" version < 4.9. This client requires server version >= 4.9");
				}
			}

			if (serverVersion >= Node.SERVER_VERSION_QUERY_SHOW)
			{
				features |= Node.HAS_QUERY_SHOW;
			}

			if (serverVersion >= Node.SERVER_VERSION_PQUERY_BATCH_ANY)
			{
				features |= Node.HAS_BATCH_ANY;
				features |= Node.HAS_PARTITION_QUERY;
			}

			if (serverVersion >= Node.SERVER_VERSION_8_1_2)
			{
				features |= Node.HAS_QUERY_OPS_PROJECTION_EXT;
			}

			if (serverVersion >= Node.SERVER_VERSION_8_2_1)
			{
				features |= Node.HAS_QUERY_ORDER_BY;
				features |= Node.HAS_VECTOR;
			}
		}

		private void ValidateClusterName(Cluster cluster, Dictionary<string, string> map)
		{
			string id;

			if (!map.TryGetValue("cluster-name", out id) || !cluster.clusterName.Equals(id))
			{
				throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost + ' ' +
						" expected cluster name '" + cluster.clusterName + "' received '" + id + "'");
			}
		}

		private void ValidateAlternateAddress(Dictionary<string, string> map, string addressCommand)
		{
			string result;

			if (!map.TryGetValue(addressCommand, out result) || result == null || result.Length == 0)
			{
				throw new AerospikeException.AlternateAddressMissing(this.name, this.primaryHost);
			}
		}

		private void SetAddress(Cluster cluster, Dictionary<string, string> map, string addressCommand, string tlsName)
		{
			string result;

			if (!map.TryGetValue(addressCommand, out result) || result == null || result.Length == 0)
			{
				// Server does not support service level call (service-clear-std, ...).
				// Load balancer detection is not possible.
				return;
			}

			List<Host> hosts = TranslateHosts(cluster, this.name, tlsName, Host.ParseServiceHosts(result));

			// Search real hosts for seed.
			foreach (Host h in hosts)
			{
				if (h.Equals(this.primaryHost))
				{
					// Found seed which is not a load balancer.
					return;
				}
			}

			// Seed not found, so seed is probably a load balancer.
			// Find first valid real host.
			foreach (Host h in hosts)
			{
				try
				{
					IPAddress[] addresses = Connection.GetHostAddresses(h.name, cluster.connectionTimeout);

					foreach (IPAddress address in addresses)
					{
						ConnectionOpen replacementMetrics =
							cluster.StartConnectionMetrics();
						bool authenticating = false;

						try
						{
							IPEndPoint socketAddress = new IPEndPoint(address, h.port);
							Connection conn = (cluster.tlsPolicy != null) ?
								new TlsConnection(
									cluster,
									tlsName,
									socketAddress,
									cluster.connectionTimeout,
									null,
									null,
									replacementMetrics) :
								new Connection(socketAddress, cluster.connectionTimeout, null);

							try
							{
								if (this.sessionToken != null)
								{
									authenticating = true;
									if (!AdminCommand.Authenticate(cluster, conn, this.sessionToken))
									{
										throw new AerospikeException("Authentication failed");
									}
									authenticating = false;
								}

								// Authenticated connection.  Set real host.
								this.primaryHost = new Host(address.ToString(), tlsName, h.port);
								this.primaryAddress = socketAddress;
								this.primaryConn.Close();
								this.primaryConn = conn;
								connectionMetrics = replacementMetrics;
								return;
							}
							catch (Exception)
							{
								replacementMetrics?.Fail(authenticating
									? ConnectionFailurePhase.Auth
									: ConnectionFailurePhase.Open);
								conn.Close();
							}
						}
						catch (Exception)
						{
							replacementMetrics?.Fail(ConnectionFailurePhase.Open);
							// Try next address.
						}
					}
				}
				catch (Exception)
				{
					// Try next host.
				}
			}

			// Failed to find a valid address. IP Address is probably internal on the cloud
			// because the server access-address is not configured.  Log warning and continue
			// with original seed.
			if (Log.InfoEnabled())
			{
				Log.Info(cluster.context, "Invalid address " + result + ". access-address is probably not configured on server.");
			}
		}

		/// <summary>
		/// Translate the addresses a node advertises. A strict miss or a translator failure skips the
		/// address. When no address is left, the first of them is thrown.
		/// </summary>
		private static List<Host> TranslateHosts(Cluster cluster, string nodeName, string tlsName, List<Host> hosts)
		{
			List<Host> translated = new List<Host>(hosts.Count);
			AerospikeException miss = null;

			foreach (Host host in hosts)
			{
				try
				{
					string tls = host.tlsName ?? tlsName;
					translated.Add(cluster.TranslateAddress(nodeName, tls, host.name, host.port));
				}
				catch (AerospikeException.TranslationMiss e)
				{
					miss ??= e;
				}
				catch (Cluster.TranslatorFailure e)
				{
					miss ??= e;
				}
			}

			if (miss != null && translated.Count == 0)
			{
				throw miss;
			}

			return translated;
		}
	}

	sealed class SwitchClear
	{
		internal IPAddress clearAddress;
		internal IPEndPoint clearSocketAddress;
		internal Connection clearConn;

		// Switch from TLS connection to non-TLS connection.
		internal SwitchClear(
			Cluster cluster,
			Connection conn,
			string tlsName,
			byte[] sessionToken,
			ConnectionOpen openingMetrics)
		{
			// Obtain non-TLS addresses.
			string command = cluster.useServicesAlternate ? "service-clear-alt" : "service-clear-std";
			Dictionary<string, string> map = Info.Request(conn, command, "node");

			if (!map.TryGetValue(command, out string result) || result == null)
			{
				throw new AerospikeException("Invalid non-TLS address response for " + command);
			}

			map.TryGetValue("node", out string nodeName);
			List<Host> hosts = Host.ParseServiceHosts(result);
			Host clearHost;
			AerospikeException miss = null;
			int translated = 0;

			// Find first valid non-TLS host.
			foreach (Host host in hosts)
			{
				try
				{
					clearHost = cluster.TranslateAddress(nodeName, tlsName, host.name, host.port);
					translated++;

					IPAddress[] addresses = Connection.GetHostAddresses(clearHost.name, cluster.connectionTimeout);

					foreach (IPAddress ia in addresses)
					{
						try
						{
							bool authenticating = false;
							clearAddress = ia;
							clearSocketAddress = new IPEndPoint(ia, clearHost.port);
							clearConn = new Connection(clearSocketAddress, cluster.connectionTimeout, null);

							try
							{
								if (sessionToken != null)
								{
									authenticating = true;
									if (!AdminCommand.Authenticate(cluster, clearConn, sessionToken))
									{
										throw new AerospikeException("Authentication failed");
									}
									authenticating = false;
								}
								return; // Authenticated clear connection.
							}
							catch (Exception)
							{
								if (authenticating)
								{
									openingMetrics?.FailPhase(
										ConnectionFailurePhase.Auth);
								}
								clearConn.Close();
							}
						}
						catch (Exception)
						{
							// Try next address.
						}
					}
				}
				catch (AerospikeException.TranslationMiss e)
				{
					miss ??= e;
				}
				catch (Cluster.TranslatorFailure e)
				{
					miss ??= e;
				}
				catch (Exception)
				{
					// Try next host.
				}
			}

			if (miss != null && translated == 0)
			{
				throw miss;
			}

			throw new AerospikeException("Invalid non-TLS address: " + result);
		}
	}
}
