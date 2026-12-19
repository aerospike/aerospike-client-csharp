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
using Aerospike.Client;
using System.Reflection;

namespace Aerospike.Test
{
	/// <summary>
	/// Reflection checks that members released before the metrics change
	/// (tag v8.6.0) still exist with the same signature.
	/// </summary>
	[TestClass]
	public class TestPublicApiCompat
	{
		private const BindingFlags Instance =
			BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;

		[TestMethod]
		public void ReleasedMembersStillExist()
		{
			// Commands that user code can subclass.
			MethodInfo setBatchRetry = typeof(AsyncCommand).GetMethod(
				"SetBatchRetry",
				BindingFlags.Instance | BindingFlags.Public,
				null,
				[typeof(AsyncCommand)],
				null);
			Assert.IsNotNull(setBatchRetry, "AsyncCommand.SetBatchRetry(AsyncCommand)");
			Assert.AreEqual(typeof(void), setBatchRetry.ReturnType);

			ConstructorInfo asyncMulti = typeof(AsyncMultiCommand).GetConstructor(
				BindingFlags.Instance | BindingFlags.Public,
				null,
				[typeof(AsyncCluster), typeof(Policy), typeof(AsyncNode), typeof(bool)],
				null);
			Assert.IsNotNull(asyncMulti, "AsyncMultiCommand(AsyncCluster, Policy, AsyncNode, bool)");

			ConstructorInfo multi = typeof(MultiCommand).GetConstructor(
				Instance,
				null,
				[typeof(Cluster), typeof(Policy), typeof(Node), typeof(bool)],
				null);
			Assert.IsNotNull(multi, "MultiCommand(Cluster, Policy, Node, bool)");
			Assert.IsTrue(multi.IsFamilyOrAssembly, "MultiCommand ctor must stay protected internal");

			// Batch node used by batch commands.
			ConstructorInfo batchNode = typeof(BatchNode).GetConstructor(
				BindingFlags.Instance | BindingFlags.Public,
				null,
				[typeof(Node), typeof(int), typeof(int)],
				null);
			Assert.IsNotNull(batchNode, "BatchNode(Node, int, int)");

			MethodInfo addKey = typeof(BatchNode).GetMethod(
				"AddKey",
				BindingFlags.Instance | BindingFlags.Public,
				null,
				[typeof(int)],
				null);
			Assert.IsNotNull(addKey, "BatchNode.AddKey(int)");
		}

		[TestMethod]
		public void ReleasedMetricsMembersStillExist()
		{
			Assert.IsNotNull(typeof(NodeMetrics).GetConstructor([typeof(MetricsPolicy)]));
			Assert.IsNotNull(typeof(NodeMetrics).GetMethod(
				"AddLatency",
				[typeof(string), typeof(Latency.LatencyType), typeof(double)]));
			Assert.IsNotNull(typeof(MetricsWriter).GetConstructor([typeof(string)]));
			Assert.IsNotNull(typeof(Node).GetMethod("GetMetrics", Type.EmptyTypes));
			Assert.IsNotNull(typeof(Node).GetMethod(
				"EnableMetrics",
				[typeof(MetricsPolicy)]));
			Assert.IsNotNull(typeof(Node).GetMethod("DisableMetrics", Type.EmptyTypes));
			Assert.IsNotNull(typeof(Cluster).GetMethod(
				"EnableMetrics",
				[typeof(MetricsPolicy)]));
			Assert.IsNotNull(typeof(Cluster).GetMethod("DisableMetrics", Type.EmptyTypes));
		}

		[TestMethod]
		public void PublicApiAddMetricsExporterIsDefaultInterfaceMethod()
		{
			MethodInfo declared = typeof(IAerospikeClient).GetMethod(
				"AddMetricsExporter",
				[typeof(IMetricsExporter)]);
			Assert.IsNotNull(declared, "IAerospikeClient.AddMetricsExporter");
			Assert.IsFalse(declared.IsAbstract, "A default interface method keeps implementers valid.");

			MethodInfo client = typeof(AerospikeClient).GetMethod(
				"AddMetricsExporter",
				[typeof(IMetricsExporter)]);
			Assert.IsNotNull(client, "AerospikeClient.AddMetricsExporter");
			Assert.IsTrue(client.IsPublic);

			MethodInfo async = typeof(AsyncClient).GetMethod(
				"AddMetricsExporter",
				[typeof(IMetricsExporter)]);
			Assert.IsNotNull(async, "AsyncClient.AddMetricsExporter");
			Assert.AreEqual(typeof(AerospikeClient), async.DeclaringType);
		}
	}
}
