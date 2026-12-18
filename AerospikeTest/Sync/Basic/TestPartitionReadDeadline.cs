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
using System.Collections.Concurrent;
using System.Diagnostics;
using Aerospike.Client;

namespace Aerospike.Test
{
	/// <summary>
	/// Sync partition scan and query response reads are bounded by totalTimeout when the
	/// server response trickles in slower than the socket timeout would ever detect.
	/// </summary>
	[TestClass]
	public class TestPartitionReadDeadline : TestSync
	{
		private const string SetName = "partreaddeadline";
		private const string BinName = "prdbin";
		private const int KeyCount = 3;
		private const int TotalTimeoutMs = 500;

		private static SlowProxy proxy;
		private static AerospikeClient proxyClient;
		private static Key[] keys;
		private static int partitionId;

		[ClassInitialize]
		public static void Prepare(TestContext testContext)
		{
			proxyClient = SlowProxy.Connect(out proxy);

			if (proxyClient == null)
			{
				return;
			}

			// Keep every record in one partition so the slowed response stays small.
			keys = new Key[KeyCount];
			keys[0] = new Key(SuiteHelpers.ns, SetName, "partreaddeadline0");
			partitionId = (int)Partition.GetPartitionId(keys[0].digest);

			int count = 1;

			for (int i = 1; count < KeyCount; i++)
			{
				Key key = new(SuiteHelpers.ns, SetName, "partreaddeadline" + i);

				if (Partition.GetPartitionId(key.digest) == partitionId)
				{
					keys[count++] = key;
				}
			}

			for (int i = 0; i < KeyCount; i++)
			{
				client.Put(null, keys[i], new Bin(BinName, i));
			}
		}

		[ClassCleanup]
		public static void Cleanup()
		{
			SlowProxy.Close(proxy, proxyClient);

			if (keys != null)
			{
				foreach (Key key in keys)
				{
					if (key != null)
					{
						client.Delete(null, key);
					}
				}
			}
		}

		[TestInitialize]
		public void Arm()
		{
			SlowProxy.SkipIfUnavailable(proxyClient);
			proxy.Arm(proxyClient, keys[0]);
		}

		[TestCleanup]
		public void Disarm()
		{
			if (proxy != null)
			{
				proxy.armed = false;
			}
		}

		[TestMethod]
		public void ScanTimesOut()
		{
			ScanPolicy policy = new(proxyClient.ScanPolicyDefault)
			{
				totalTimeout = TotalTimeoutMs
			};

			int count = 0;
			Stopwatch sw = Stopwatch.StartNew();

			try
			{
				proxyClient.ScanPartitions(policy, PartitionFilter.Id(partitionId), SuiteHelpers.ns, SetName,
					(key, rec) => Interlocked.Increment(ref count));
				Assert.Fail("Expected timeout. Received " + count + " records after " + sw.ElapsedMilliseconds + " ms");
			}
			catch (AerospikeException.Timeout)
			{
				TestReadDeadline.AssertElapsed(sw);
			}
		}

		[TestMethod]
		public void ScanWithoutTotalTimeoutCompletes()
		{
			ScanPolicy policy = new(proxyClient.ScanPolicyDefault)
			{
				totalTimeout = 0
			};

			ConcurrentDictionary<long, bool> received = new();

			proxyClient.ScanPartitions(policy, PartitionFilter.Id(partitionId), SuiteHelpers.ns, SetName,
				(key, rec) => received[rec.GetLong(BinName)] = true);

			Assert.AreEqual(KeyCount, received.Count);

			for (int i = 0; i < KeyCount; i++)
			{
				Assert.IsTrue(received.ContainsKey(i), "Missing record " + i);
			}
		}

		[TestMethod]
		public void QueryRecordSetTimesOut()
		{
			QueryPolicy policy = new(proxyClient.QueryPolicyDefault)
			{
				totalTimeout = TotalTimeoutMs
			};

			Statement stmt = new();
			stmt.SetNamespace(SuiteHelpers.ns);
			stmt.SetSetName(SetName);

			int count = 0;
			Stopwatch sw = Stopwatch.StartNew();

			try
			{
				using (RecordSet rs = proxyClient.QueryPartitions(policy, stmt, PartitionFilter.Id(partitionId)))
				{
					while (rs.Next())
					{
						count++;
					}
				}
				Assert.Fail("Expected timeout. Received " + count + " records after " + sw.ElapsedMilliseconds + " ms");
			}
			catch (AerospikeException.Timeout)
			{
				TestReadDeadline.AssertElapsed(sw);
			}
		}

		[TestMethod]
		public void QueryListenerTimesOut()
		{
			QueryPolicy policy = new(proxyClient.QueryPolicyDefault)
			{
				totalTimeout = TotalTimeoutMs
			};

			Statement stmt = new();
			stmt.SetNamespace(SuiteHelpers.ns);
			stmt.SetSetName(SetName);

			int count = 0;
			Stopwatch sw = Stopwatch.StartNew();

			try
			{
				proxyClient.Query(policy, stmt, PartitionFilter.Id(partitionId),
					(key, rec) => Interlocked.Increment(ref count));
				Assert.Fail("Expected timeout. Received " + count + " records after " + sw.ElapsedMilliseconds + " ms");
			}
			catch (AerospikeException.Timeout)
			{
				TestReadDeadline.AssertElapsed(sw);
			}
		}
	}
}
