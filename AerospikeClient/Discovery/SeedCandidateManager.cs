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
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;

namespace Aerospike.Client
{
	/// <summary>
	/// Schedule periodic seed candidate refreshes: either a dedicated background
	/// thread (<see cref="DiscoveryExecutionMode.THREAD"/>) or the cluster tend thread
	/// (<see cref="DiscoveryExecutionMode.TEND"/>).
	/// </summary>
	internal sealed class SeedCandidateManager
	{
		internal const int MaxOverruns = 3;

		private readonly ISeedCandidateProvider provider;
		private readonly string clusterName;
		private readonly Host[] staticSeeds;
		private readonly SeedMergePolicy mergePolicy;
		private readonly DiscoveryExecutionMode executionMode;
		private readonly int refreshIntervalMs;
		private readonly int refreshTimeoutMs;
		private readonly int tendRefreshDeadlineMs;
		private readonly bool periodic;
		private readonly Action<Host[]> publisher;
		private readonly Log.Context logContext;

		private volatile Host[] snapshot = Array.Empty<Host>();
		private Host[] initSeeds = Array.Empty<Host>();
		private int overrunCount;
		private volatile bool deadlineCircuitOpen;
		private volatile bool closed;
		private volatile bool initialRefreshDone;
		private volatile bool initialRefreshAbandoned;
		private volatile bool urgentRequested;
		private long lastUrgentMs;

		private readonly object refreshLock = new object();
		private Thread refreshThread;
		private readonly AutoResetEvent wakeEvent = new AutoResetEvent(false);
		private readonly ManualResetEventSlim initialRefreshEvent = new ManualResetEventSlim(false);

		internal SeedCandidateManager(
			ISeedCandidateProvider provider,
			ClientPolicy policy,
			Host[] staticSeeds,
			Action<Host[]> publisher,
			Log.Context logContext)
		{
			ArgumentNullException.ThrowIfNull(provider);
			this.publisher = publisher ?? throw new ArgumentNullException(nameof(publisher));
			this.logContext = logContext;
			this.clusterName = policy.clusterName;
			this.staticSeeds = (Host[])(staticSeeds ?? Array.Empty<Host>()).Clone();
			this.mergePolicy = policy.seedMergePolicy;
			this.executionMode = policy.discoveryExecutionMode;
			this.refreshIntervalMs = policy.discoveryRefreshIntervalMs;
			this.refreshTimeoutMs = policy.discoveryRefreshTimeoutMs;
			this.tendRefreshDeadlineMs = policy.discoveryTendRefreshDeadlineMs;
			this.periodic = provider.NeedsPeriodicRefresh();
			bool threaded = periodic && executionMode != DiscoveryExecutionMode.TEND;
			this.provider = provider is DnsSeedCandidateProvider dnsProvider
				? dnsProvider.WithModeDefault(threaded ? DiscoveryExecutionMode.THREAD : DiscoveryExecutionMode.TEND)
				: provider;

			if (executionMode == DiscoveryExecutionMode.TEND && periodic && !this.provider.SupportsDeadline())
			{
				throw new AerospikeException(
					"A seed candidate provider that needs periodic refresh must support a deadline " +
					"when discoveryExecutionMode is TEND");
			}

			if (executionMode == DiscoveryExecutionMode.THREAD && periodic && refreshTimeoutMs <= 0)
			{
				throw new AerospikeException(
					"Invalid discovery refresh timeout: " + refreshTimeoutMs + ". Must be > 0");
			}

			if (executionMode == DiscoveryExecutionMode.THREAD && periodic)
			{
				if (this.provider is DnsSeedCandidateProvider dns && dns.Timeout > refreshTimeoutMs)
				{
					throw new AerospikeException("DNS seed provider timeout " + dns.Timeout +
						" must be less or equal to the discovery refresh timeout " + refreshTimeoutMs);
				}

				if (this.provider is AwsEc2TagSeedCandidateProvider aws)
				{
					if (aws.Timeout > refreshTimeoutMs)
					{
						throw new AerospikeException("AWS EC2 seed provider timeout " + aws.Timeout +
							" must be less or equal to the discovery refresh timeout " + refreshTimeoutMs);
					}
				}
			}

			Validate(policy.tendInterval);
		}

		internal ISeedCandidateProvider Provider => provider;

		internal int OverrunCount => overrunCount;

		internal bool IsDeadlineCircuitOpen => deadlineCircuitOpen;

		internal bool HasRefreshThread => refreshThread != null;

		internal void Validate(int tendInterval)
		{
			if (!periodic)
			{
				return;
			}

			if (refreshIntervalMs < tendInterval)
			{
				throw new AerospikeException("Discovery refresh interval " + refreshIntervalMs +
					" must be greater or equal to the tend interval " + tendInterval);
			}

			if (executionMode != DiscoveryExecutionMode.TEND)
			{
				return;
			}

			if (tendRefreshDeadlineMs <= 0 || tendRefreshDeadlineMs > tendInterval / 2)
			{
				throw new AerospikeException("Invalid discovery tend refresh deadline: " + tendRefreshDeadlineMs +
					". Must be > 0 and <= tend interval / 2 (" + (tendInterval / 2) + ")");
			}

			if (provider is DnsSeedCandidateProvider dns)
			{
				int timeout = dns.Timeout;

				if (timeout > tendRefreshDeadlineMs)
				{
					throw new AerospikeException("DNS seed provider timeout " + timeout +
						" must be less or equal to the discovery tend refresh deadline " + tendRefreshDeadlineMs);
				}
			}

			if (provider is AwsEc2TagSeedCandidateProvider aws)
			{
				int timeout = aws.Timeout;

				if (timeout > tendRefreshDeadlineMs)
				{
					throw new AerospikeException("AWS EC2 seed provider timeout " + timeout +
						" must be less or equal to the discovery tend refresh deadline " + tendRefreshDeadlineMs);
				}
			}
		}

		/// <summary>
		/// Perform the initial refresh. In <see cref="DiscoveryExecutionMode.THREAD"/> with a
		/// periodic provider, also start the background refresh loop.
		/// </summary>
		internal void Start()
		{
			if (periodic && executionMode == DiscoveryExecutionMode.THREAD)
			{
				refreshThread = new Thread(RefreshLoop)
				{
					IsBackground = true,
					Name = "aerospike-seed-refresh"
				};
				refreshThread.Start();
				return;
			}

			Host[] discovered = RefreshOrEmpty(0, out Exception error);
			Host[] merged = Merge(discovered, true);
			PublishSnapshot(merged);
			initSeeds = merged;
			MarkInitialRefreshDone();

			if (merged.Length == 0 && (error != null || provider is not StaticSeedCandidateProvider))
			{
				throw SeedDiscoveryFailed(error);
			}
		}

		/// <summary>
		/// In <see cref="DiscoveryExecutionMode.THREAD"/> with a periodic provider, wait for the
		/// first snapshot up to <see cref="ClientPolicy.discoveryRefreshTimeoutMs"/>.
		/// On timeout, keep whatever <see cref="Merge"/> leaves from static seeds (FR-1 / FR-41);
		/// throw <see cref="ResultCode.SEED_DISCOVERY_FAILED"/> only when none remain.
		/// </summary>
		internal void AwaitInitialRefresh()
		{
			if (!periodic || executionMode != DiscoveryExecutionMode.THREAD)
			{
				return;
			}

			if (!initialRefreshEvent.Wait(refreshTimeoutMs))
			{
				Exception timeoutError = new AerospikeException(
					"First refresh did not complete within the discovery refresh timeout " +
					refreshTimeoutMs + "ms");

				lock (refreshLock)
				{
					if (!initialRefreshDone)
					{
						initialRefreshAbandoned = true;

						if (Log.WarnEnabled())
						{
							Log.Warn(logContext, "Seed candidate provider " + ProviderName(provider) +
								" failed: " + timeoutError.Message);
						}

						Host[] merged = Merge(Array.Empty<Host>(), true);
						PublishSnapshot(merged);
						initSeeds = merged;

						if (merged.Length == 0)
						{
							throw SeedDiscoveryFailed(timeoutError);
						}

						return;
					}
				}
			}

			if (snapshot.Length == 0 && initSeeds.Length == 0)
			{
				throw SeedDiscoveryFailed(null);
			}
		}

		private AerospikeException SeedDiscoveryFailed(Exception error)
		{
			string reason = error != null ?
				"failed and no seed host is left: " + error.Message :
				"returned no hosts and no seed host is left";

			return new AerospikeException(ResultCode.SEED_DISCOVERY_FAILED,
				"Seed candidate provider " + ProviderName(provider) + ' ' + reason +
				". Merge policy: " + mergePolicy.ToString().ToLowerInvariant() +
				", configured seeds: " + staticSeeds.Length, error);
		}

		/// <summary>
		/// Tend or app thread. Returns the immutable snapshot. Never blocks. Never calls the provider.
		/// </summary>
		internal Host[] GetCandidates()
		{
			return snapshot;
		}

		/// <summary>
		/// Wake the background loop in <see cref="DiscoveryExecutionMode.THREAD"/> mode when the
		/// cluster has zero active nodes. Honored at most once per <see cref="refreshIntervalMs"/>.
		/// No-op in <see cref="DiscoveryExecutionMode.TEND"/>.
		/// </summary>
		internal void RequestUrgentRefresh()
		{
			if (!periodic || executionMode != DiscoveryExecutionMode.THREAD || closed)
			{
				return;
			}

			long now = Environment.TickCount64;

			if (urgentRequested && now - lastUrgentMs < refreshIntervalMs)
			{
				return;
			}

			urgentRequested = true;
			lastUrgentMs = now;
			wakeEvent.Set();
		}

		/// <summary>
		/// Tend-thread periodic refresh under a measured deadline
		/// (<see cref="DiscoveryExecutionMode.TEND"/> only).
		/// </summary>
		internal void Tend(int tendCount, int tendInterval)
		{
			if (!periodic || executionMode != DiscoveryExecutionMode.TEND || deadlineCircuitOpen || closed)
			{
				return;
			}

			int period = refreshIntervalMs / tendInterval;

			if (period <= 0 || tendCount % period != 0)
			{
				return;
			}

			Stopwatch sw = Stopwatch.StartNew();
			Host[] hosts = RefreshOrEmpty(tendCount, out Exception error);
			sw.Stop();
			long elapsed = sw.ElapsedMilliseconds;

			// FR-41: publish a successful late refresh (including empty REPLACE); failures keep last.
			if (error == null && hosts != null)
			{
				PublishSnapshot(Merge(hosts, false));
			}

			if (elapsed <= tendRefreshDeadlineMs)
			{
				Interlocked.Exchange(ref overrunCount, 0);
				return;
			}

			int count = Interlocked.Increment(ref overrunCount);

			if (Log.WarnEnabled())
			{
				Log.Warn(logContext, "Seed candidate refresh took " + elapsed +
					"ms, exceeding tend deadline " + tendRefreshDeadlineMs +
					"ms. Consecutive overruns: " + count);
			}

			if (count >= MaxOverruns)
			{
				deadlineCircuitOpen = true;
				// Keep the last published snapshot (do not restore init seeds).
				Log.Error(logContext, "Seed candidate provider exceeded tend deadline " + count +
					" consecutive times. Provider disabled for this client and the last published seeds kept");
			}
		}

		private int closeOnce;

		internal void Close()
		{
			if (Interlocked.CompareExchange(ref closeOnce, 1, 0) != 0)
			{
				return;
			}

			closed = true;

			try
			{
				wakeEvent.Set();
			}
			catch (ObjectDisposedException)
			{
			}

			Thread thread = refreshThread;
			bool joined = true;

			if (thread != null)
			{
				joined = thread.Join(refreshTimeoutMs > 0 ? refreshTimeoutMs : 10000);

				if (!joined && Log.WarnEnabled())
				{
					Log.Warn(logContext, "Seed candidate refresh thread did not stop within " +
						refreshTimeoutMs + "ms");
				}

				refreshThread = null;
			}

			try
			{
				provider.Close();
			}
			catch (Exception e)
			{
				if (Log.WarnEnabled())
				{
					Log.Warn(logContext, "Seed candidate provider " + ProviderName(provider) +
						" close failed: " + e.Message);
				}
			}

			// Only dispose sync events after the refresh thread has stopped; otherwise
			// RefreshLoop may hit ObjectDisposedException on WaitOne.
			if (joined)
			{
				wakeEvent.Dispose();
				initialRefreshEvent.Dispose();
			}
		}

		internal Host[] Merge(Host[] discovered, bool init)
		{
			discovered ??= Array.Empty<Host>();

			switch (mergePolicy)
			{
				case SeedMergePolicy.REPLACE:
					if (!init)
					{
						return Distinct(discovered);
					}
					return Distinct(staticSeeds, discovered);

				case SeedMergePolicy.DISCOVERY_ONLY:
					return Distinct(discovered.Length > 0 ? discovered : staticSeeds);

				default:
					return Distinct(staticSeeds, discovered);
			}
		}

		internal static string ProviderName(ISeedCandidateProvider provider)
		{
			if (provider is StaticSeedCandidateProvider)
			{
				return "static";
			}

			if (provider is DnsSeedCandidateProvider)
			{
				return "dns";
			}

			if (provider is AwsEc2TagSeedCandidateProvider)
			{
				return "aws-tags";
			}

			return provider.GetType().FullName;
		}

		internal static string TranslatorName(IAddressTranslator translator)
		{
			if (translator is PassThroughAddressTranslator)
			{
				return "pass-through";
			}

			if (translator is PortMapAddressTranslator)
			{
				return "port-map";
			}

			if (translator is StaticMapAddressTranslator)
			{
				return "static-map";
			}

			return translator.GetType().FullName;
		}

		private void RefreshLoop()
		{
			long tendIteration = 0;

			while (!closed)
			{
				bool init;
				bool abandoned;

				lock (refreshLock)
				{
					init = !initialRefreshDone;
					abandoned = initialRefreshAbandoned;
				}

				Stopwatch sw = Stopwatch.StartNew();
				Host[] discovered = RefreshOrEmpty(tendIteration++, out Exception error);
				sw.Stop();
				CheckThreadOverrun(sw.ElapsedMilliseconds);

				Host[] merged = Merge(discovered ?? Array.Empty<Host>(), init);

				if (init)
				{
					lock (refreshLock)
					{
						initSeeds = merged;
						PublishSnapshot(merged);
						MarkInitialRefreshDone();
					}

					if (abandoned && error != null && Log.WarnEnabled())
					{
						Log.Warn(logContext, "Seed candidate refresh failed: " + error.Message);
					}
					else if (error != null && merged.Length == 0 && Log.WarnEnabled())
					{
						Log.Warn(logContext, "Seed candidate provider " + ProviderName(provider) +
							" failed and no seed host is left: " + error.Message);
					}
				}
				else if (error == null && discovered != null)
				{
					// Successful periodic refresh, including an empty REPLACE result.
					PublishSnapshot(merged);
				}

				if (closed)
				{
					break;
				}

				try
				{
					wakeEvent.WaitOne(refreshIntervalMs);
				}
				catch (ObjectDisposedException)
				{
					break;
				}
			}
		}

		/// <summary>
		/// Thread-mode FR-41: measure every refresh against <see cref="refreshTimeoutMs"/>. A late
		/// success is still published; count overruns with no trip and no reset.
		/// </summary>
		private void CheckThreadOverrun(long elapsedMs)
		{
			if (executionMode != DiscoveryExecutionMode.THREAD || elapsedMs <= refreshTimeoutMs)
			{
				return;
			}

			int count = Interlocked.Increment(ref overrunCount);

			if (Log.WarnEnabled())
			{
				Log.Warn(logContext, "Seed candidate refresh took " + elapsedMs +
					"ms, exceeding refresh timeout " + refreshTimeoutMs + "ms. Overruns: " + count);
			}
		}

		private void MarkInitialRefreshDone()
		{
			initialRefreshDone = true;
			initialRefreshEvent.Set();
		}

		private Host[] RefreshOrEmpty(long tendIteration, out Exception error)
		{
			error = null;

			try
			{
				return Candidates(tendIteration);
			}
			catch (Exception e)
			{
				error = e;

				if (Log.WarnEnabled())
				{
					Log.Warn(logContext, "Seed candidate provider " + ProviderName(provider) +
						" failed: " + e.Message);
				}

				return null;
			}
		}

		private Host[] Candidates(long tendIteration)
		{
			SeedCandidateContext ctx = new SeedCandidateContext(clusterName, staticSeeds, tendIteration);
			List<Host> hosts = provider.RefreshSeedCandidates(ctx);

			// Null means the provider failed the call the same way as throwing; keep last-good.
			if (hosts == null)
			{
				return null;
			}

			Host[] list = hosts.ToArray();

			for (int i = 0; i < list.Length; i++)
			{
				string reason = InvalidReason(list[i]);

				if (reason != null)
				{
					throw new AerospikeException("Seed candidate provider " + ProviderName(provider) +
						" returned invalid host at index " + i + ": " + reason);
				}
			}

			return list;
		}

		private string InvalidReason(Host host)
		{
			if (host == null)
			{
				return "host is null";
			}

			foreach (Host seed in staticSeeds)
			{
				if (seed.Equals(host))
				{
					return null;
				}
			}

			if (string.IsNullOrEmpty(host.name))
			{
				return "host " + host + " has a null or empty name";
			}

			if (!Cluster.IsValidPort(host.port))
			{
				return "host " + host + " has port " + host.port + " outside 1-65535";
			}

			return null;
		}

		private void PublishSnapshot(Host[] hosts)
		{
			Host[] copy = hosts ?? Array.Empty<Host>();
			snapshot = copy;

			try
			{
				publisher(copy);
			}
			catch (Exception e)
			{
				if (Log.WarnEnabled())
				{
					Log.Warn(logContext, "Seed candidate publish failed: " + e.Message);
				}
			}
		}

		private static Host[] Distinct(params Host[][] lists)
		{
			HashSet<Host> set = new HashSet<Host>();
			List<Host> result = new List<Host>();

			foreach (Host[] list in lists)
			{
				if (list == null)
				{
					continue;
				}

				foreach (Host host in list)
				{
					if (set.Add(host))
					{
						result.Add(host);
					}
				}
			}

			return result.ToArray();
		}
	}
}
