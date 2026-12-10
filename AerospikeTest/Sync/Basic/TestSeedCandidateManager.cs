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
using System.Collections.Generic;
using Aerospike.Client;

namespace Aerospike.Test
{
	/// <summary>
	/// M-2..M-8 / SeedRefresher cadence, exception keep, overrun, and trip.
	/// </summary>
	[TestClass]
	public class TestSeedCandidateManager
	{
		private static readonly Host[] Init = [new Host("10.0.0.1", 3000)];
		private static readonly Host A = new Host("10.0.0.2", 3000);
		private static readonly Host B = new Host("10.0.0.3", 3000);

		[TestMethod]
		public void CallsProviderOncePerThirtyTends()
		{
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(true) { Next = [A] };
			SeedCandidateManager manager = Create(provider, 30000);

			manager.Start();

			for (int tendCount = 1; tendCount <= 89; tendCount++)
			{
				manager.Tend(tendCount, 1000);
				Assert.AreEqual(1 + tendCount / 30, provider.Calls, "tendCount " + tendCount);
			}

			manager.Tend(90, 1000);
			Assert.AreEqual(4, provider.Calls);
			Assert.AreEqual(A.name, manager.GetCandidates()[0].name);
			manager.Close();
		}

		[TestMethod]
		public void ProviderThrowableKeepsSnapshot()
		{
			Host[] snapshot = Init;
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(true) { Next = [A] };
			SeedCandidateManager manager = Create(provider, 1000, h => snapshot = h);

			manager.Start();
			manager.Tend(1, 1000);
			Assert.AreEqual(A.name, snapshot[0].name);
			Host[] lastGood = snapshot;

			provider.Error = new InvalidOperationException("runtime");
			provider.Next = [B];
			manager.Tend(2, 1000);
			Assert.AreSame(lastGood, snapshot);

			provider.Error = null;
			provider.Next = null;
			manager.Tend(3, 1000);
			Assert.AreSame(lastGood, snapshot);

			provider.Next = [B];
			manager.Tend(4, 1000);
			Assert.AreEqual(B.name, snapshot[0].name);
			Assert.AreEqual(0, manager.OverrunCount);
			Assert.IsFalse(manager.IsDeadlineCircuitOpen);
			manager.Close();
		}

		[TestMethod]
		public void OverrunStillPublishesLateSuccess()
		{
			Host[] snapshot = Init;
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(true) { Next = [A] };
			SeedCandidateManager manager = Create(provider, 1000, h => snapshot = h, tendDeadlineMs: 20);

			manager.Start();
			manager.Tend(1, 1000);
			Assert.AreEqual(A.name, snapshot[0].name);

			provider.SleepMs = 50;
			provider.Next = [B];
			long begin = Environment.TickCount64;
			manager.Tend(2, 1000);
			long elapsed = Environment.TickCount64 - begin;

			Assert.IsTrue(elapsed >= 40, "tend returned after " + elapsed + "ms");
			// FR-41: a successful late refresh is published.
			Assert.AreEqual(B.name, snapshot[0].name);
			Assert.AreEqual(1, manager.OverrunCount);
			Assert.IsFalse(manager.IsDeadlineCircuitOpen);

			manager.Tend(3, 1000);
			Assert.AreEqual(2, manager.OverrunCount);
			Assert.AreEqual(B.name, snapshot[0].name);

			provider.SleepMs = 0;
			manager.Tend(4, 1000);
			Assert.AreEqual(0, manager.OverrunCount);
			Assert.AreEqual(B.name, snapshot[0].name);
			manager.Close();
		}

		[TestMethod]
		public void ThreeConsecutiveOverrunsTripKeepsLastPublished()
		{
			Host[] snapshot = Init;
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(true) { Next = [A] };
			SeedCandidateManager manager = Create(provider, 1000, h => snapshot = h, tendDeadlineMs: 20);

			manager.Start();
			manager.Tend(1, 1000);
			Assert.AreEqual(A.name, snapshot[0].name);

			provider.SleepMs = 40;
			provider.Next = [B];

			for (int i = 1; i <= 3; i++)
			{
				manager.Tend(1 + i, 1000);
				Assert.AreEqual(i, manager.OverrunCount);
			}

			Assert.IsTrue(manager.IsDeadlineCircuitOpen);
			// FR-41: after the breaker trips, keep the last published snapshot (not init seeds).
			Assert.AreEqual(B.name, snapshot[0].name);
			Host[] lastPublished = snapshot;

			int calls = provider.Calls;

			for (int tendCount = 10; tendCount < 100; tendCount++)
			{
				manager.Tend(tendCount, 1000);
			}

			Assert.AreEqual(calls, provider.Calls);
			Assert.AreSame(lastPublished, snapshot);
			manager.Close();
		}

		[TestMethod]
		public void NoPeriodicRefreshDoesNoWork()
		{
			Host[] snapshot = Init;
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(false) { Next = [A] };
			ClientPolicy policy = new ClientPolicy
			{
				discoveryExecutionMode = DiscoveryExecutionMode.TEND,
				tendInterval = 1000,
				discoveryRefreshIntervalMs = 1000,
				discoveryTendRefreshDeadlineMs = 20
			};
			SeedCandidateManager manager = new SeedCandidateManager(
				provider, policy, Init, h => snapshot = h, Log.Context.Empty);

			manager.Start();

			for (int tendCount = 1; tendCount <= 100; tendCount++)
			{
				manager.Tend(tendCount, 1000);
			}

			Assert.AreEqual(1, provider.Calls);
			Assert.AreEqual(Init[0].name, snapshot[0].name);
			manager.Close();
		}

		[TestMethod]
		public void RejectInvalidTendRefreshDeadline()
		{
			ClientPolicy policy = new ClientPolicy
			{
				discoveryExecutionMode = DiscoveryExecutionMode.TEND,
				tendInterval = 1000,
				discoveryRefreshIntervalMs = 1000,
				discoveryTendRefreshDeadlineMs = 600
			};

			AerospikeException ex = Assert.Throws<AerospikeException>(() =>
				new SeedCandidateManager(new TestSeedMergePolicy.TestProvider(true), policy, Init, _ => { },
					Log.Context.Empty));
			StringAssert.Contains(ex.Message, "tend refresh deadline");
		}

		[TestMethod]
		public void ThreadModeFirstRefreshTimeoutKeepsStaticSeeds()
		{
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(true)
			{
				SleepMs = 400,
				Next = [A]
			};
			Host[] snapshot = null;
			SeedCandidateManager manager = CreateThread(provider, Init, SeedMergePolicy.DISCOVERY_ONLY,
				h => snapshot = h, refreshTimeoutMs: 50, refreshIntervalMs: 30000);

			manager.Start();
			manager.AwaitInitialRefresh();

			Assert.IsNotNull(snapshot);
			Assert.AreEqual(1, snapshot.Length);
			Assert.AreEqual(Init[0].name, snapshot[0].name);
			Assert.AreEqual(Init[0].name, manager.GetCandidates()[0].name);

			Assert.IsTrue(SpinWait.SpinUntil(() =>
			{
				foreach (Host host in manager.GetCandidates())
				{
					if (host.name == A.name)
					{
						return true;
					}
				}
				return false;
			}, 2000), "late first refresh should publish discovered hosts");
			Assert.IsTrue(manager.OverrunCount >= 1);
			Assert.IsFalse(manager.IsDeadlineCircuitOpen);
			manager.Close();
		}

		[TestMethod]
		public void ThreadModeFirstRefreshTimeoutThrowsWhenNoSeedLeft()
		{
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(true)
			{
				SleepMs = 400,
				Next = [A]
			};
			SeedCandidateManager manager = CreateThread(provider, [], SeedMergePolicy.MERGE,
				_ => { }, refreshTimeoutMs: 50, refreshIntervalMs: 30000);

			manager.Start();
			AerospikeException ex = Assert.Throws<AerospikeException>(manager.AwaitInitialRefresh);
			Assert.AreEqual(ResultCode.SEED_DISCOVERY_FAILED, ex.Result);
			StringAssert.Contains(ex.Message, "First refresh did not complete");
			manager.Close();
		}

		[TestMethod]
		public void ThreadModeOverrunIncrementsWithoutTrip()
		{
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(true)
			{
				SleepMs = 80,
				Next = [A]
			};
			SeedCandidateManager manager = CreateThread(provider, Init, SeedMergePolicy.DISCOVERY_ONLY,
				_ => { }, refreshTimeoutMs: 20, refreshIntervalMs: 1000);

			manager.Start();
			manager.AwaitInitialRefresh();

			Assert.IsTrue(SpinWait.SpinUntil(() => manager.OverrunCount >= 2, 5000),
				"expected at least two thread-mode overruns, got " + manager.OverrunCount);
			Assert.IsFalse(manager.IsDeadlineCircuitOpen);
			manager.Close();
		}

		[TestMethod]
		public void ThreadModeUrgentRefreshHonoredAtMostOncePerInterval()
		{
			TestSeedMergePolicy.TestProvider provider = new TestSeedMergePolicy.TestProvider(true)
			{
				Next = [A]
			};
			SeedCandidateManager manager = CreateThread(provider, Init, SeedMergePolicy.DISCOVERY_ONLY,
				_ => { }, refreshTimeoutMs: 2000, refreshIntervalMs: 5000);

			manager.Start();
			manager.AwaitInitialRefresh();
			int afterFirst = provider.Calls;

			manager.RequestUrgentRefresh();
			manager.RequestUrgentRefresh();
			manager.RequestUrgentRefresh();

			Assert.IsTrue(SpinWait.SpinUntil(() => provider.Calls > afterFirst, 2000));
			int afterUrgent = provider.Calls;
			Thread.Sleep(200);
			Assert.AreEqual(afterUrgent, provider.Calls);
			manager.Close();
		}

		private static SeedCandidateManager Create(
			TestSeedMergePolicy.TestProvider provider,
			int refreshIntervalMs,
			Action<Host[]> publisher = null,
			int tendDeadlineMs = 20)
		{
			ClientPolicy policy = new ClientPolicy
			{
				discoveryExecutionMode = DiscoveryExecutionMode.TEND,
				tendInterval = 1000,
				discoveryRefreshIntervalMs = refreshIntervalMs,
				discoveryTendRefreshDeadlineMs = tendDeadlineMs,
				seedMergePolicy = SeedMergePolicy.DISCOVERY_ONLY
			};
			return new SeedCandidateManager(
				provider, policy, Init, publisher ?? (_ => { }), Log.Context.Empty);
		}

		private static SeedCandidateManager CreateThread(
			TestSeedMergePolicy.TestProvider provider,
			Host[] staticSeeds,
			SeedMergePolicy mergePolicy,
			Action<Host[]> publisher,
			int refreshTimeoutMs,
			int refreshIntervalMs)
		{
			ClientPolicy policy = new ClientPolicy
			{
				discoveryExecutionMode = DiscoveryExecutionMode.THREAD,
				tendInterval = 1000,
				discoveryRefreshIntervalMs = refreshIntervalMs,
				discoveryRefreshTimeoutMs = refreshTimeoutMs,
				seedMergePolicy = mergePolicy
			};
			return new SeedCandidateManager(
				provider, policy, staticSeeds, publisher, Log.Context.Empty);
		}
	}
}
