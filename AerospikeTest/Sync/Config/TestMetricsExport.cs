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
using Aerospike.Client.Config;
using System.Reflection;
using System.Reflection.Emit;

namespace Aerospike.Test
{
	[TestClass]
	public class TestMetricsExport : TestSync
	{
		[TestMethod]
		public void MetricsSnapshotPublicScopesHaveExactShape()
		{
			AssertPublicShape<ClusterMetricsSnapshot>(
				(nameof(ClusterMetricsSnapshot.ConnectionsInUse), typeof(int)),
				(nameof(ClusterMetricsSnapshot.ConnectionsInPool), typeof(int)),
				(nameof(ClusterMetricsSnapshot.ActiveNodes), typeof(int)),
				(nameof(ClusterMetricsSnapshot.RecoverQueueSize), typeof(int)),
				(nameof(ClusterMetricsSnapshot.ConnectionsOpened), typeof(long)),
				(nameof(ClusterMetricsSnapshot.ConnectionsClosed), typeof(long)),
				(nameof(ClusterMetricsSnapshot.InvalidNodes), typeof(long)),
				(nameof(ClusterMetricsSnapshot.CommandCount), typeof(long)),
				(nameof(ClusterMetricsSnapshot.CommandRetries), typeof(long)),
				(nameof(ClusterMetricsSnapshot.ClientTimeouts), typeof(long)),
				(nameof(ClusterMetricsSnapshot.ServerTimeouts), typeof(long)),
				(nameof(ClusterMetricsSnapshot.BatchPartialFailures), typeof(long)),
				(nameof(ClusterMetricsSnapshot.Latency), typeof(ClusterLatencyMetricsSnapshot)),
				(nameof(ClusterMetricsSnapshot.Validation), typeof(ValidationMetricsSnapshot)),
				(nameof(ClusterMetricsSnapshot.RecoverEnqueued), typeof(long)),
				(nameof(ClusterMetricsSnapshot.RecoverCompleted), typeof(long)),
				(nameof(ClusterMetricsSnapshot.RecoverAborted), typeof(long)),
				(nameof(ClusterMetricsSnapshot.TimeoutImmediate), typeof(long)),
				(nameof(ClusterMetricsSnapshot.QueryRecordsQueued), typeof(long)),
				(nameof(ClusterMetricsSnapshot.QueryServersConcurrent), typeof(long)),
				(nameof(ClusterMetricsSnapshot.QueryAbandoned), typeof(long)),
				(nameof(ClusterMetricsSnapshot.CpuPercent), typeof(double)),
				(nameof(ClusterMetricsSnapshot.MemoryBytes), typeof(long)),
				(nameof(ClusterMetricsSnapshot.TendDuration), typeof(IReadOnlyList<long>)));
			AssertPublicShape<ValidationMetricsSnapshot>(
				(nameof(ValidationMetricsSnapshot.OpenFailures), typeof(long)),
				(nameof(ValidationMetricsSnapshot.TlsHandshakeFailures), typeof(long)),
				(nameof(ValidationMetricsSnapshot.AuthFailures), typeof(long)));
			AssertPublicShape<NodeMetricsSnapshot>(
				(nameof(NodeMetricsSnapshot.Name), typeof(string)),
				(nameof(NodeMetricsSnapshot.Address), typeof(string)),
				(nameof(NodeMetricsSnapshot.Port), typeof(int)),
				(nameof(NodeMetricsSnapshot.ErrorRate), typeof(int)),
				(nameof(NodeMetricsSnapshot.Connections), typeof(ConnectionMetricsSnapshot)),
				(nameof(NodeMetricsSnapshot.Latency), typeof(NodeLatencyMetricsSnapshot)),
				(nameof(NodeMetricsSnapshot.Namespaces), typeof(IReadOnlyList<NamespaceMetricsSnapshot>)));
			AssertPublicShape<ConnectionMetricsSnapshot>(
				(nameof(ConnectionMetricsSnapshot.InUse), typeof(int)),
				(nameof(ConnectionMetricsSnapshot.InPool), typeof(int)),
				(nameof(ConnectionMetricsSnapshot.Opened), typeof(long)),
				(nameof(ConnectionMetricsSnapshot.Closed), typeof(long)),
				(nameof(ConnectionMetricsSnapshot.PoolExhausted), typeof(long)),
				(nameof(ConnectionMetricsSnapshot.OpenFailures), typeof(long)),
				(nameof(ConnectionMetricsSnapshot.TlsHandshakeFailures), typeof(long)),
				(nameof(ConnectionMetricsSnapshot.AuthFailures), typeof(long)));
			AssertPublicShape<NamespaceMetricsSnapshot>(
				(nameof(NamespaceMetricsSnapshot.Name), typeof(string)),
				(nameof(NamespaceMetricsSnapshot.Errors), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.ClientTimeouts), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.ServerTimeouts), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.Timeouts), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.KeyBusy), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.RecordTooBig), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.DeviceOverload), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.BytesIn), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.BytesOut), typeof(long)),
				(nameof(NamespaceMetricsSnapshot.Latency), typeof(NamespaceLatencyMetricsSnapshot)));
			AssertPublicShape<ClusterLatencyMetricsSnapshot>(
				(nameof(ClusterLatencyMetricsSnapshot.Read), typeof(LatencyHistogramSnapshot)),
				(nameof(ClusterLatencyMetricsSnapshot.Write), typeof(LatencyHistogramSnapshot)),
				(nameof(ClusterLatencyMetricsSnapshot.Batch), typeof(LatencyHistogramSnapshot)),
				(nameof(ClusterLatencyMetricsSnapshot.Query), typeof(LatencyHistogramSnapshot)));
			AssertPublicShape<NodeLatencyMetricsSnapshot>(
				(nameof(NodeLatencyMetricsSnapshot.Connection), typeof(LatencyHistogramSnapshot)));
			AssertPublicShape<NamespaceLatencyMetricsSnapshot>(
				(nameof(NamespaceLatencyMetricsSnapshot.Read), typeof(LatencyHistogramSnapshot)),
				(nameof(NamespaceLatencyMetricsSnapshot.Write), typeof(LatencyHistogramSnapshot)),
				(nameof(NamespaceLatencyMetricsSnapshot.Batch), typeof(LatencyHistogramSnapshot)),
				(nameof(NamespaceLatencyMetricsSnapshot.Query), typeof(LatencyHistogramSnapshot)));
			AssertPublicShape<LatencyHistogramSnapshot>(
				(nameof(LatencyHistogramSnapshot.Buckets), typeof(IReadOnlyList<long>)),
				(nameof(LatencyHistogramSnapshot.Sum), typeof(long)),
				(nameof(LatencyHistogramSnapshot.Count), typeof(long)),
				(nameof(LatencyHistogramSnapshot.Min), typeof(long)),
				(nameof(LatencyHistogramSnapshot.Max), typeof(long)));
		}

		[TestMethod]
		public void MetricsSnapshotIsAlwaysAvailable()
		{
			if (client.Cluster.MetricsEnabled)
			{
				client.DisableMetrics();
			}

			MetricsSnapshot before = client.GetMetricsSnapshot();
			Assert.IsFalse(before.MetricsEnabled);
			Assert.IsNotNull(before.Cluster);
			Assert.IsNotNull(before.Cluster.Latency);
			Assert.IsNotNull(before.Cluster.Validation);
			Assert.IsNotNull(before.Usage);
			Assert.IsNotNull(before.Nodes);
			Assert.AreEqual(client.Nodes.Length, before.Nodes.Count);
			Assert.IsTrue(before.Nodes.All(node =>
				node.Latency != null &&
				node.Connections != null &&
				node.Namespaces != null));

			MetricsPolicy policy = new()
			{
				OperationalEnabled = false,
				UsageEnabled = true,
				Exporter = MetricsExporterMode.None
			};

			client.EnableMetrics(policy);
			Key key = new(
				SuiteHelpers.ns,
				SuiteHelpers.set,
				"metrics-tier-matrix");
			client.Get(null, key);
			MetricsSnapshot active = client.GetMetricsSnapshot();
			Assert.IsTrue(active.MetricsEnabled);
			Assert.IsFalse(active.OperationalMetricsEnabled);
			Assert.IsTrue(active.UsageMetricsEnabled);
			Assert.AreEqual(0L, active.Cluster.CommandCount);
			Assert.IsTrue(active.Usage.ApiBlocking > 0);
			Assert.AreEqual(0, active.Nodes.Sum(node => node.Namespaces.Count));
			Assert.AreEqual(
				active.Nodes.Sum(node => node.Connections.InPool),
				active.Cluster.ConnectionsInPool);
			Assert.AreEqual(
				active.Nodes.Sum(node => node.Connections.InUse),
				active.Cluster.ConnectionsInUse);

			client.DisableMetrics();
			MetricsSnapshot frozen = client.GetMetricsSnapshot();
			Assert.IsFalse(frozen.MetricsEnabled);
			Assert.IsFalse(frozen.OperationalMetricsEnabled);
			Assert.IsTrue(frozen.UsageMetricsEnabled);
			Assert.AreEqual(active.Usage.ApiBlocking, frozen.Usage.ApiBlocking);
		}

		[TestMethod]
		public void MetricsSnapshotIsRetainableImmutableAndOrdered()
		{
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				UsageEnabled = true
			};
			client.EnableMetrics(policy);

			try
			{
				MetricsSnapshot retained = client.GetMetricsSnapshot();
				long retainedCommands = retained.Cluster.CommandCount;
				long retainedBlocking = retained.Usage.ApiBlocking;
				Key key = new(
					SuiteHelpers.ns,
					SuiteHelpers.set,
					"metrics-snapshot-immutable");

				client.Put(null, key, new Bin("m", 1));
				MetricsSnapshot current = client.GetMetricsSnapshot();

				Assert.AreEqual(retainedCommands, retained.Cluster.CommandCount);
				Assert.AreEqual(retainedBlocking, retained.Usage.ApiBlocking);
				Assert.IsTrue(current.Cluster.CommandCount > retainedCommands);
				Assert.IsTrue(current.Usage.ApiBlocking > retainedBlocking);
				Assert.IsTrue(
					current.Cluster.Latency.Write.Buckets.Sum() >
					retained.Cluster.Latency.Write.Buckets.Sum());
				CollectionAssert.AreEqual(
					current.Nodes.Select(node => node.Name)
						.OrderBy(name => name, StringComparer.Ordinal)
						.ToArray(),
					current.Nodes.Select(node => node.Name).ToArray());

				IList<NodeMetricsSnapshot> nodes =
					(IList<NodeMetricsSnapshot>)current.Nodes;
				AssertThrows<NotSupportedException>(() =>
					nodes.Add(current.Nodes[0]));

				IDictionary<string, string> labels =
					(IDictionary<string, string>)current.Labels;
				AssertThrows<NotSupportedException>(() =>
					labels.Add("new", "value"));
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsSnapshotFreezesOperationalProcessMetricsOnDisable()
		{
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true
			});
			client.DisableMetrics();

			MetricsSnapshot first = client.GetMetricsSnapshot();
			Thread.Sleep(25);
			MetricsSnapshot second = client.GetMetricsSnapshot();

			Assert.IsFalse(first.MetricsEnabled);
			Assert.AreEqual(
				first.Cluster.CpuPercent,
				second.Cluster.CpuPercent);
			Assert.AreEqual(
				first.Cluster.MemoryBytes,
				second.Cluster.MemoryBytes);
		}

		[TestMethod]
		public void MetricsFrozenNodeMovesToDepartedAfterDisable()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 5000
				""");
			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None
			});
			Node node = scope.Client.Cluster.Nodes[0];
			string nodeName = node.Name;
			scope.Client.DisableMetrics();

			MethodInfo removeNodes = typeof(Cluster).GetMethod(
				"RemoveNodes",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Assert.IsNotNull(removeNodes);
			removeNodes.Invoke(
				scope.Client.Cluster,
				[new HashSet<Node>(ReferenceEqualityComparer.Instance) { node }]);

			MetricsSnapshot snapshot = scope.Client.GetMetricsSnapshot();
			Assert.IsFalse(snapshot.Nodes.Any(current => current.Name == nodeName));
			Assert.IsTrue(snapshot.NodesDeparted.Any(
				current => current.Name == nodeName));
		}

		[TestMethod]
		public void MetricsCloseFinalIncludesAlreadyInactiveNode()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				""");
			CountingExporter exporter = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};
			policy.AddExporter(exporter);
			scope.Client.EnableMetrics(policy);
			Node node = scope.Client.Cluster.Nodes[0];
			string nodeName = node.Name;
			FieldInfo active = typeof(Node).GetField(
				"active",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Assert.IsNotNull(active);
			active.SetValue(node, false);

			scope.Client.Close();

			Assert.IsNotNull(exporter.LastSnapshot);
			Assert.IsTrue(exporter.LastSnapshot.NodesDeparted.Any(
				current => current.Name == nodeName));
		}

		[TestMethod]
		public void MetricsDisableNormalizesInactiveNodeExactlyOnce()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 5000
				""");
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.None,
				ExportInterval = TimeSpan.FromHours(1)
			};
			scope.Client.EnableMetrics(policy);
			Node node = scope.Client.Cluster.Nodes[0];
			FieldInfo active = typeof(Node).GetField(
				"active",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Assert.IsNotNull(active);
			active.SetValue(node, false);

			scope.Client.DisableMetrics();
			NodeMetricsSnapshot before =
				scope.Client.GetMetricsSnapshot()
					.NodesDeparted.Single(
						current => current.Name == node.Name);
			MetricsSnapshot frozen =
				scope.Client.GetMetricsSnapshot();
			Assert.IsFalse(frozen.FileNodes.Any(
				current => current.Name == node.Name));
			Assert.AreEqual(
				1,
				frozen.NodesDeparted.Count(
					current => current.Name == node.Name));

			FieldInfo managerField = typeof(Cluster).GetField(
				"metricsManager",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Assert.IsNotNull(managerField);
			((MetricsManager)managerField.GetValue(scope.Client.Cluster))
				.OnNodeRemoved(node);
			NodeMetricsSnapshot after =
				scope.Client.GetMetricsSnapshot()
					.NodesDeparted.Single(
						current => current.Name == node.Name);

			Assert.AreEqual(
				before.Connections.Opened,
				after.Connections.Opened);
			Assert.AreEqual(
				before.Connections.Closed,
				after.Connections.Closed);
		}

		[TestMethod]
		public void MetricsFrozenFileProcessValuesMatchFinalExport()
		{
			CountingExporter exporter = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};
			policy.AddExporter(exporter);
			client.EnableMetrics(policy);
			client.DisableMetrics();

			MetricsSnapshot final = exporter.LastSnapshot;
			MetricsSnapshot pulled = client.GetMetricsSnapshot();
			Assert.IsNotNull(final.File);
			Assert.IsNotNull(pulled.File);
			Assert.AreEqual(
				final.File.CpuPercent,
				pulled.File.CpuPercent);
			Assert.AreEqual(
				final.File.MemoryBytes,
				pulled.File.MemoryBytes);
		}

		[TestMethod]
		public void MetricsRemovalWaitsForDisableRollback()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				""");
			BlockingRollbackListener listener = new();
			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Listener = listener
			});
			Node node = scope.Client.Cluster.Nodes[0];
			Exception disableFailure = null;
			Task disable = Task.Run(() =>
			{
				try
				{
					scope.Client.DisableMetrics();
				}
				catch (Exception e)
				{
					disableFailure = e;
				}
			});
			Assert.IsTrue(
				listener.DisableEntered.Wait(
					TimeSpan.FromSeconds(5)));

			ManualResetEventSlim removalStarted = new(false);
			Task removal = Task.Run(() =>
			{
				removalStarted.Set();
				MethodInfo removeNodes = typeof(Cluster).GetMethod(
					"RemoveNodes",
					BindingFlags.Instance |
						BindingFlags.NonPublic);
				Assert.IsNotNull(removeNodes);
				removeNodes.Invoke(
					scope.Client.Cluster,
					[new HashSet<Node> { node }]);
			});
			Assert.IsTrue(
				removalStarted.Wait(TimeSpan.FromSeconds(5)));
			try
			{
				Assert.IsFalse(
					removal.Wait(TimeSpan.FromMilliseconds(100)),
					"Removal must wait for the lifecycle rollback.");
			}
			finally
			{
				listener.DisableRelease.Set();
			}
			Assert.IsTrue(disable.Wait(TimeSpan.FromSeconds(5)));
			Assert.IsTrue(removal.Wait(TimeSpan.FromSeconds(5)));
			Assert.IsInstanceOfType<InvalidOperationException>(
				disableFailure);
			Assert.AreEqual(2, listener.EnableCount);
			Assert.AreEqual(1, listener.NodeCloseCount);
		}

		[TestMethod]
		public void MetricsPolicyResolvesSourceAwareExporterDefaults()
		{
			MetricsPolicy legacyDefault = new();
			Assert.AreEqual(
				MetricsExporterMode.File,
				legacyDefault.ResolveExporterMode());

			MetricsPolicy listenerPolicy = new()
			{
				Listener = new EmptyMetricsListener()
			};
			Assert.AreEqual(
				MetricsExporterMode.None,
				listenerPolicy.ResolveExporterMode());

			CountingExporter exporter = new();
			MetricsPolicy custom = new();
			custom.AddExporter(exporter);
			custom.AddExporter(exporter);
			Assert.AreEqual(
				MetricsExporterMode.Custom,
				custom.ResolveExporterMode());
			Assert.AreEqual(1, custom.Exporters.Count);

			MetricsPolicy copy = new(custom);
			Assert.AreEqual(1, copy.Exporters.Count);
			Assert.AreSame(exporter, copy.Exporters[0]);
		}

		[TestMethod]
		public void MetricsConfigurationParsesDurationsAndSizes()
		{
			Assert.AreEqual(
				TimeSpan.FromMilliseconds(500),
				MetricsConfigurationParser.ParseDuration("500ms", "test"));
			Assert.AreEqual(
				TimeSpan.FromMinutes(2),
				MetricsConfigurationParser.ParseDuration("2m", "test"));
			Assert.AreEqual(
				1024L * 1024L,
				MetricsConfigurationParser.ParseSize("1mb", "test"));
			Assert.AreEqual(
				0L,
				MetricsConfigurationParser.ParseSize("0", "test"));
			Assert.AreEqual(
				2L * 1024L * 1024L * 1024L,
				MetricsConfigurationParser.ParseSize("2GB", "test"));
			AssertThrows<AerospikeException>(() =>
				MetricsConfigurationParser.ParseDuration("0s", "test"));
			AssertThrows<AerospikeException>(() =>
				MetricsConfigurationParser.ParseDuration(
					long.MaxValue + "h",
					"test"));
			AssertThrows<AerospikeException>(() =>
				MetricsConfigurationParser.ParseSize("-1", "test"));
			AssertThrows<AerospikeException>(() =>
				MetricsConfigurationParser.ParseSize(
					long.MaxValue + "gb",
					"test"));
		}

		[TestMethod]
		public void MetricsConfigurationReloadPreservesExporterBaselineAndRejectsInvalid()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				""");
			CountingExporter exporter = new();
			MetricsPolicy baseline = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};
			baseline.AddExporter(exporter);
			scope.Client.EnableMetrics(baseline);

			scope.RewriteYaml(MetricsConfigYaml("none", "40ms"));
			Assert.AreEqual(
				MetricsExporterMode.None,
				scope.Client.Cluster.MetricsPolicy.ResolveExporterMode());
			Assert.AreEqual(
				TimeSpan.FromMilliseconds(40),
				scope.Client.Cluster.MetricsPolicy.ExportInterval);

			scope.RewriteYaml(MetricsConfigYaml("custom", "40ms"));
			Assert.IsTrue(exporter.WaitForCount(1, TimeSpan.FromSeconds(5)));
			Assert.AreSame(
				exporter,
				scope.Client.Cluster.MetricsPolicy.Exporters.Single());

			scope.RewriteYaml(MetricsConfigYaml("custom", "0ms"));
			Assert.AreEqual(
				TimeSpan.FromMilliseconds(40),
				scope.Client.Cluster.MetricsPolicy.ExportInterval);
			Assert.AreEqual(
				MetricsExporterMode.Custom,
				scope.Client.Cluster.MetricsPolicy.ResolveExporterMode());
		}

		[TestMethod]
		public void MetricsYamlOmittedExporterPreservesBaselineChannels()
		{
			const string initialYaml = """
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				""";
			const string omittedExporterYaml = """
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				  metrics:
				    enabled: true
				    export_interval: 1h
				""";

			using (ConfigClientScope customScope =
				ConfigClientScope.Create(initialYaml))
			{
				CountingExporter exporter = new();
				MetricsPolicy baseline = new()
				{
					Exporter = MetricsExporterMode.Custom,
					ExportInterval = TimeSpan.FromHours(1)
				};
				baseline.AddExporter(exporter);
				customScope.Client.EnableMetrics(baseline);
				customScope.RewriteYaml(omittedExporterYaml);

				Assert.AreEqual(
					MetricsExporterMode.Custom,
					customScope.Client.Cluster.MetricsPolicy
						.ResolveExporterMode());
				Assert.AreSame(
					exporter,
					customScope.Client.Cluster.MetricsPolicy
						.Exporters.Single());
			}

			using ConfigClientScope listenerScope =
				ConfigClientScope.Create(initialYaml);
			EmptyMetricsListener listener = new();
			listenerScope.Client.EnableMetrics(new MetricsPolicy
			{
				Listener = listener,
				ExportInterval = TimeSpan.FromHours(1)
			});
			listenerScope.RewriteYaml(omittedExporterYaml);

			Assert.AreEqual(
				MetricsExporterMode.None,
				listenerScope.Client.Cluster.MetricsPolicy
					.ResolveExporterMode());
			Assert.AreSame(
				listener,
				listenerScope.Client.Cluster.MetricsPolicy.Listener);
		}

		[TestMethod]
		public void MetricsYamlPublishesOneIdentityGeneration()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(
				MetricsIdentityYaml(
					"initial-app",
					"initial-region",
					true));
			Assert.AreEqual(
				"initial-app",
				scope.Client.GetMetricsSnapshot().AppId);

			scope.RewriteYaml(MetricsIdentityYaml(
				"active-app",
				"active-region",
				true));
			MetricsSnapshot active =
				scope.Client.GetMetricsSnapshot();
			Assert.AreEqual("active-app", active.AppId);
			Assert.AreEqual(
				"active-region",
				active.Labels["region"]);
			Assert.AreEqual(
				"active-app",
				active.File.AppId);

			scope.RewriteYaml(MetricsIdentityYaml(
				"disabled-app",
				"disabled-region",
				false));
			MetricsSnapshot frozen =
				scope.Client.GetMetricsSnapshot();
			Assert.AreEqual("active-app", frozen.AppId);
			Assert.AreEqual(
				"active-region",
				frozen.Labels["region"]);
			Assert.AreEqual(
				"active-app",
				frozen.File.AppId);
		}

		[TestMethod]
		public void MetricsEnableRollsBackReporterStartFailure()
		{
			FieldInfo managerField = typeof(Cluster).GetField(
				"metricsManager",
				BindingFlags.Instance | BindingFlags.NonPublic);
			MetricsManager manager =
				(MetricsManager)managerField.GetValue(client.Cluster);
			FieldInfo starter = typeof(MetricsManager).GetField(
				"ReporterStarter",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Assert.IsNotNull(starter);
			object original = starter.GetValue(manager);
			starter.SetValue(manager, null);
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom
			};
			policy.AddExporter(new CountingExporter());

			try
			{
				AssertThrows<NullReferenceException>(
					() => client.EnableMetrics(policy));
				Assert.IsFalse(client.Cluster.MetricsEnabled);
				Assert.IsNull(client.Cluster.Nodes[0].GetMetrics());
			}
			finally
			{
				starter.SetValue(manager, original);
			}
		}

		[TestMethod]
		public void MetricsEnableRollsBackWriterConstructionFailure()
		{
			FieldInfo managerField = typeof(Cluster).GetField(
				"metricsManager",
				BindingFlags.Instance | BindingFlags.NonPublic);
			MetricsManager manager =
				(MetricsManager)managerField.GetValue(client.Cluster);
			FieldInfo factory = typeof(MetricsManager).GetField(
				"WriterFactory",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Assert.IsNotNull(factory);
			object original = factory.GetValue(manager);
			factory.SetValue(manager, null);

			try
			{
				AssertThrows<NullReferenceException>(() =>
					client.EnableMetrics(new MetricsPolicy
					{
						Exporter = MetricsExporterMode.File,
						ReportDir = Path.Combine(
							Path.GetTempPath(),
							$"unused-{Guid.NewGuid():N}")
					}));
				Assert.IsFalse(client.Cluster.MetricsEnabled);
				Assert.IsNull(client.Cluster.Nodes[0].GetMetrics());
			}
			finally
			{
				factory.SetValue(manager, original);
			}
		}

		[TestMethod]
		public void MetricsYamlReporterFailureKeepsPreviousRevision()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				""");
			CountingExporter exporter = new();
			MetricsPolicy baseline = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};
			baseline.AddExporter(exporter);
			scope.Client.EnableMetrics(baseline);
			scope.RewriteYaml(MetricsConfigYaml("none", "1h"));

			IConfigProvider provider =
				ConfigTestHelpers.GetConfigProvider(scope.Client);
			IConfigurationData previousData = provider.ConfigurationData;
			MetricsPolicy previousPolicy =
				scope.Client.Cluster.MetricsPolicy;
			FieldInfo managerField = typeof(Cluster).GetField(
				"metricsManager",
				BindingFlags.Instance | BindingFlags.NonPublic);
			MetricsManager manager =
				(MetricsManager)managerField.GetValue(scope.Client.Cluster);
			FieldInfo starter = typeof(MetricsManager).GetField(
				"ReporterStarter",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Assert.IsNotNull(starter);
			object original = starter.GetValue(manager);
			starter.SetValue(manager, null);

			try
			{
				File.WriteAllText(
					scope.YamlPath,
					MetricsConfigYaml("custom", "1h"));
				AssertThrows<TargetInvocationException>(() =>
					ConfigTestHelpers.TriggerConfigReload(scope.Client));
				Assert.AreSame(previousData, provider.ConfigurationData);
				Assert.AreSame(
					previousPolicy,
					scope.Client.Cluster.MetricsPolicy);
				Assert.AreEqual(
					MetricsExporterMode.None,
					scope.Client.Cluster.MetricsPolicy.ResolveExporterMode());
				Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			}
			finally
			{
				starter.SetValue(manager, original);
			}
		}

		[TestMethod]
		public void MetricsYamlStageDoesNotReuseStaleKeys()
		{
			// StageConfig binds into fresh data. A key that a later file drops must not
			// survive the reload.
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  read:
				    max_retries: 20
				    socket_timeout: 750
				""");
			IConfigProvider provider =
				ConfigTestHelpers.GetConfigProvider(scope.Client);
			Assert.AreEqual(
				20,
				provider.ConfigurationData.dynamicConfig.read.max_retries);
			ConfigTestHelpers.WaitForReadMaxRetries(scope.Client, 20);

			scope.RewriteYaml("""
				version: 1.2.0
				dynamic:
				  read:
				    socket_timeout: 800
				""");

			IConfigurationData reloaded = provider.ConfigurationData;
			Assert.AreEqual(800, reloaded.dynamicConfig.read.socket_timeout);
			Assert.IsNull(
				reloaded.dynamicConfig.read.max_retries,
				"max_retries was removed from the file");
			Assert.AreEqual(
				new Policy().maxRetries,
				ConfigTestHelpers.GetMergedReadPolicy(scope.Client).maxRetries);
		}

		[TestMethod]
		public void MetricsReporterExportsPeriodicAndFinalSnapshots()
		{
			CountingExporter exporter = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromMilliseconds(25)
			};
			policy.AddExporter(exporter);

			client.EnableMetrics(policy);

			try
			{
				Assert.IsTrue(exporter.WaitForCount(1, TimeSpan.FromSeconds(5)));
				Assert.IsTrue(exporter.LastSnapshot.MetricsEnabled);
			}
			finally
			{
				client.DisableMetrics();
			}

			Assert.IsTrue(exporter.Count >= 2);
			Assert.IsTrue(exporter.LastSnapshot.MetricsEnabled);
		}

		[TestMethod]
		public void MetricsReporterIsolatesFinalFailures()
		{
			ThrowingExporter failing = new();
			CountingExporter healthy = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};
			policy.AddExporter(failing);
			policy.AddExporter(healthy);

			client.EnableMetrics(policy);
			client.DisableMetrics();

			Assert.AreEqual(1, failing.Count);
			Assert.AreEqual(1, healthy.Count);
		}

		[TestMethod]
		public void MetricsReporterSharesSnapshotInOrderWithoutDisposingExporters()
		{
			List<string> calls = new();
			OwnedExporter first = new("first", calls);
			OwnedExporter second = new("second", calls);
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};
			policy.AddExporter(first);
			policy.AddExporter(second);

			client.EnableMetrics(policy);
			client.DisableMetrics();

			CollectionAssert.AreEqual(
				new[] { "first", "second" },
				calls);
			Assert.AreSame(first.Snapshot, second.Snapshot);
			Assert.IsFalse(first.Disposed);
			Assert.IsFalse(second.Disposed);
		}

		[TestMethod]
		public void ApplicationOwnedMetricsWriterReceivesFilePayload()
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-custom-writer-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);

			try
			{
				using MetricsWriter writer = new(reportDir);
				FilePayloadExporter capture = new();
				MetricsPolicy policy = new()
				{
					Exporter = MetricsExporterMode.Custom,
					ExportInterval = TimeSpan.FromHours(1)
				};
				policy.AddExporter(writer);
				policy.AddExporter(capture);

				client.EnableMetrics(policy);
				client.DisableMetrics();

				Assert.IsNotNull(capture.Snapshot?.File);
				Assert.AreEqual(
					2,
					File.ReadAllLines(
						Directory.GetFiles(reportDir, "metrics-*.log").Single()).Length);
			}
			finally
			{
				if (client.Cluster.MetricsEnabled)
				{
					client.DisableMetrics();
				}
				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsWriterAcceptsPullSnapshotsInEveryLifecycleState()
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-pull-writer-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);

			try
			{
				using MetricsWriter writer = new(reportDir);
				writer.Export(client.GetMetricsSnapshot());
				client.EnableMetrics(new MetricsPolicy
				{
					Exporter = MetricsExporterMode.None
				});
				writer.Export(client.GetMetricsSnapshot());
				client.DisableMetrics();
				writer.Export(client.GetMetricsSnapshot());

				Assert.AreEqual(
					4,
					File.ReadAllLines(
						Directory.GetFiles(
							reportDir,
							"metrics-*.log").Single()).Length);
			}
			finally
			{
				if (client.Cluster.MetricsEnabled)
				{
					client.DisableMetrics();
				}
				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsDisableFreezesManualWriterFilePayload()
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-frozen-writer-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);

			try
			{
				client.EnableMetrics(new MetricsPolicy
				{
					Exporter = MetricsExporterMode.None
				});
				client.DisableMetrics();
				Node node = client.Cluster.Nodes[0];
				long retryCount = client.GetClusterStats().RetryCount;
				long errorCount = node.GetErrorCount();

				using MetricsWriter writer = new(reportDir);
				writer.Export(client.GetMetricsSnapshot());

				client.Cluster.AddRetry();
				client.Cluster.AddDelayQueueTimeout();
				node.AddError(SuiteHelpers.ns);

				Assert.AreEqual(
					retryCount + 1,
					client.GetClusterStats().RetryCount);
				Assert.AreEqual(errorCount + 1, node.GetErrorCount());
				writer.Export(client.GetMetricsSnapshot());

				string[] lines = File.ReadAllLines(
					Directory.GetFiles(reportDir, "metrics-*.log").Single());
				Assert.AreEqual(3, lines.Length);
				Assert.AreEqual(
					RemoveTimestamp(lines[1]),
					RemoveTimestamp(lines[2]));
			}
			finally
			{
				if (client.Cluster.MetricsEnabled)
				{
					client.DisableMetrics();
				}
				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsFileCountersUseClusterCounters()
		{
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			});

			try
			{
				MetricsFileFields before =
					client.GetMetricsSnapshot().File;

				client.Cluster.AddCommandCount();
				client.Cluster.AddRetry();
				client.Cluster.AddDelayQueueTimeout();

				MetricsFileFields after =
					client.GetMetricsSnapshot().File;
				// The file counts come from the always-on cluster counters, not from the store.
				Assert.AreEqual(before.CommandCount + 1, after.CommandCount);
				Assert.AreEqual(before.RetryCount + 1, after.RetryCount);
				Assert.AreEqual(
					before.DelayQueueTimeoutCount + 1,
					after.DelayQueueTimeoutCount);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsExternalConnectionLatencyUsesNodeAndFileConnScopes()
		{
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true
			});

			try
			{
				Node node = client.Cluster.Nodes[0];
				node.GetMetrics().AddLatency(
					"must-not-be-a-namespace",
					Latency.LatencyType.CONN,
					1);

				MetricsSnapshot snapshot = client.GetMetricsSnapshot();
				NodeMetricsSnapshot canonical = snapshot.Nodes.Single(
					item => item.Name == node.Name);
				List<FileRow> rows = ParseNodeRows(
					ExportFileLines(snapshot)[0],
					node.Name);

				Assert.AreEqual(1L, canonical.Latency.Connection.Buckets.Sum());
				Assert.IsFalse(canonical.Namespaces.Any(
					item => item.Name == "must-not-be-a-namespace"));
				Assert.AreEqual(
					1L,
					rows.Single(item => item.Name == string.Empty).Conn.Sum());
				Assert.IsFalse(rows.Any(item =>
					item.Name != string.Empty && item.Conn.Sum() != 0));

				ConnectionOpen connection =
					client.Cluster.StartConnectionMetrics(node);
				connection.Succeed(node);
				MetricsSnapshot afterConnection =
					client.GetMetricsSnapshot();
				NodeMetricsSnapshot canonicalAfterConnection =
					afterConnection.Nodes.Single(
						item => item.Name == node.Name);
				Assert.AreEqual(
					2L,
					canonicalAfterConnection.Latency.Connection.Buckets.Sum(),
					"A successful connection must add exactly one sample.");
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsFileEmptyNameRowKeepsInfoBytes()
		{
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true
			});

			try
			{
				Node node = client.Cluster.Nodes[0];
				// The tend and the info calls add bytes to the empty-name namespace, which
				// has no data latency. The connection latency makes the file write its row.
				node.AddBytesIn(null, 11);
				node.AddBytesOut(null, 7);

				// Stage wrote a row only for a namespace with a histogram. Bytes alone make
				// no row. The shared client may already hold connection latency, so the test
				// takes a reading first and compares against it.
				MetricsSnapshot bytesOnly = client.GetMetricsSnapshot();
				long connectionBefore = bytesOnly.Nodes
					.Single(item => item.Name == node.Name)
					.Latency.Connection.Buckets.Sum();
				Assert.AreEqual(
					connectionBefore > 0,
					ParseNodeRows(ExportFileLines(bytesOnly)[0], node.Name)
						.Any(item => item.Name.Length == 0));

				node.GetMetrics().AddLatency("not-a-namespace", Latency.LatencyType.CONN, 1);

				MetricsSnapshot snapshot = client.GetMetricsSnapshot();
				NamespaceMetricsSnapshot empty = snapshot.Nodes
					.Single(item => item.Name == node.Name)
					.Namespaces.Single(item => item.Name.Length == 0);
				FileRow row = ParseNodeRows(ExportFileLines(snapshot)[0], node.Name)
					.Single(item => item.Name.Length == 0);

				Assert.IsTrue(empty.BytesIn >= 11);
				Assert.IsTrue(empty.BytesOut >= 7);
				Assert.AreEqual(empty.BytesIn, row.BytesIn);
				Assert.AreEqual(empty.BytesOut, row.BytesOut);
				Assert.AreEqual(connectionBefore + 1, row.Conn.Sum());
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsFileMultiNamespaceBatchBytesAreProratedAcrossNamespaceRows()
		{
			const string first = "metrics-bytes-file-a";
			const string second = "metrics-bytes-file-b";
			// The scripted server gives a node with no data traffic. The tend stops, so no info
			// call adds bytes.
			using MetricsRecordTestServer server = new("BB9METRICSREC01");
			using AerospikeClient scripted = MetricsRecordTestServer.CreateClient(
				[SuiteHelpers.ns],
				server);
			scripted.EnableMetrics(MetricsRecordTestServer.CreateMetricsPolicy(1));
			Node node = scripted.Cluster.Nodes[0];
			// The empty-name row can hold info bytes. The test compares it with a reading
			// taken before the batch.
			MetricsSnapshot before = scripted.GetMetricsSnapshot();
			long emptyInBefore = EmptyNameBytesIn(before, node);
			long emptyOutBefore = EmptyNameBytesOut(before, node);

			MetricsTestState.RecordBatchSuccess(
				scripted.Cluster.MetricsStore,
				node,
				null,
				[first, second],
				1234,
				5678,
				[(first, 100, 30), (second, 300, 10)]);

			MetricsSnapshot snapshot = scripted.GetMetricsSnapshot();
			List<FileRow> rows = ParseNodeRows(ExportFileLines(snapshot)[0], node.Name);

			// The shares follow the row bytes and add up to the actual bytes.
			FileRow firstRow = rows.Single(item => item.Name == first);
			FileRow secondRow = rows.Single(item => item.Name == second);
			Assert.AreEqual(925L, firstRow.BytesIn);
			Assert.AreEqual(1419L, firstRow.BytesOut);
			Assert.AreEqual(309L, secondRow.BytesIn);
			Assert.AreEqual(4259L, secondRow.BytesOut);
			NodeMetricsSnapshot view = snapshot.Nodes.Single(item => item.Name == node.Name);
			Assert.AreEqual(925L, MetricsTestState.FindNamespace(view, first).BytesIn);
			Assert.AreEqual(4259L, MetricsTestState.FindNamespace(view, second).BytesOut);
			Assert.AreEqual(emptyInBefore, EmptyNameBytesIn(snapshot, node));
			Assert.AreEqual(emptyOutBefore, EmptyNameBytesOut(snapshot, node));

			// The writer adds a synthetic empty-name row when connection latency exists. That
			// row shows the info bytes only.
			foreach (FileRow row in rows.Where(item => item.Name.Length == 0))
			{
				Assert.AreEqual(emptyInBefore, row.BytesIn);
				Assert.AreEqual(emptyOutBefore, row.BytesOut);
			}
		}

		private static long EmptyNameBytesIn(MetricsSnapshot snapshot, Node node)
		{
			return snapshot.Nodes.Single(item => item.Name == node.Name)
				.Namespaces.Where(item => item.Name.Length == 0).Sum(item => item.BytesIn);
		}

		private static long EmptyNameBytesOut(MetricsSnapshot snapshot, Node node)
		{
			return snapshot.Nodes.Single(item => item.Name == node.Name)
				.Namespaces.Where(item => item.Name.Length == 0).Sum(item => item.BytesOut);
		}

		[TestMethod]
		public void MetricsSnapshotCopiesExternalMutationsOnceForPublicAndFilePayloads()
		{
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true
			});

			try
			{
				Node node = client.Cluster.Nodes[0];
				NodeMetrics metrics = node.GetMetrics();
				const string ns = "external-copy";
				Task writer = Task.Run(() =>
				{
					for (int i = 0; i < 500; i++)
					{
						// The file skips a namespace without latency, so the latency sample
						// comes before the bytes.
						metrics.AddLatency(
							ns,
							Latency.LatencyType.READ,
							1);
						metrics.BytesInCounter.Increment(ns);
						metrics.AddLatency(
							ns,
							Latency.LatencyType.CONN,
							1);
					}
				});

				for (int i = 0; i < 25; i++)
				{
					MetricsSnapshot snapshot = client.GetMetricsSnapshot();
					NodeMetricsSnapshot canonical = snapshot.Nodes.Single(
						item => item.Name == node.Name);
					NamespaceMetricsSnapshot canonicalNs =
						canonical.Namespaces.SingleOrDefault(
							item => item.Name == ns);
					List<FileRow> rows = ParseNodeRows(
						ExportFileLines(snapshot)[0],
						node.Name);
					FileRow fileNs = rows.SingleOrDefault(
						item => item.Name == ns);

					Assert.AreEqual(
						canonicalNs?.BytesIn ?? 0,
						fileNs?.BytesIn ?? 0);
					Assert.AreEqual(
						canonicalNs?.Latency.Read.Buckets.Sum() ?? 0,
						fileNs?.Read.Sum() ?? 0);
					Assert.AreEqual(
						canonical.Latency.Connection.Buckets.Sum(),
						rows.Where(item => item.Name == string.Empty)
							.SelectMany(item => item.Conn)
							.Sum());
				}
				writer.GetAwaiter().GetResult();

				MetricsSnapshot copied = client.GetMetricsSnapshot();
				NodeMetricsSnapshot copiedNode = copied.Nodes.Single(
					item => item.Name == node.Name);
				List<FileRow> copiedRows = ParseNodeRows(
					ExportFileLines(copied)[0],
					node.Name);
				long copiedBytes = copiedNode.Namespaces.Single(
					item => item.Name == ns).BytesIn;
				long copiedConnections =
					copiedNode.Latency.Connection.Buckets.Sum();
				long copiedFileBytes =
					copiedRows.Single(item => item.Name == ns).BytesIn;
				long copiedFileConnections =
					copiedRows.Single(item => item.Name == string.Empty)
						.Conn.Sum();

				metrics.BytesInCounter.Increment(ns, 10);
				metrics.AddLatency(ns, Latency.LatencyType.CONN, 1);

				Assert.AreEqual(
					copiedBytes,
					copiedNode.Namespaces.Single(
						item => item.Name == ns).BytesIn);
				Assert.AreEqual(
					copiedConnections,
					copiedNode.Latency.Connection.Buckets.Sum());
				Assert.AreEqual(500L, copiedBytes);
				Assert.AreEqual(500L, copiedConnections);
				Assert.AreEqual(500L, copiedFileBytes);
				Assert.AreEqual(500L, copiedFileConnections);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsShapeReloadPreservesByteCounters()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				  metrics:
				    enabled: true
				    exporter: none
				    latency_columns: 3
				    extended:
				      operational:
				        enabled: true
				""");
			Node node = scope.Client.Cluster.Nodes[0];
			NodeMetrics metrics = node.GetMetrics();
			metrics.BytesInCounter.Increment(SuiteHelpers.ns, 42);

			scope.RewriteYaml("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				  metrics:
				    enabled: true
				    exporter: none
				    latency_columns: 5
				    extended:
				      operational:
				        enabled: true
				""");

			Assert.AreSame(metrics, node.GetMetrics());
			Assert.AreEqual(
				42L,
				node.GetMetrics().BytesInCounter.GetCountByNS(
					SuiteHelpers.ns));
			Assert.AreEqual(
				5,
				scope.Client.Cluster.MetricsPolicy.LatencyColumns);
		}

		[TestMethod]
		public void NodeMetricsRemainMutableAndIdentityStableUntilDisable()
		{
			client.DisableMetrics();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.None,
				LatencyColumns = 3
			};
			client.EnableMetrics(policy);
			Node node = client.Cluster.Nodes[0];
			NodeMetrics metrics = node.GetMetrics();

			Assert.IsNotNull(metrics);
			metrics.BytesInCounter.Increment(SuiteHelpers.ns, 17);
			metrics.AddLatency(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1);
			Histograms original = metrics.Histograms;

			node.ReshapeMetrics(new MetricsPolicy(policy)
			{
				LatencyColumns = 5
			});

			Assert.AreSame(metrics, node.GetMetrics());
			Assert.AreNotSame(original, metrics.Histograms);
			Assert.AreEqual(
				17L,
				metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns));
			metrics.AddLatency(
				SuiteHelpers.ns,
				Latency.LatencyType.READ,
				1);

			client.DisableMetrics();

			// The frozen store keeps the node counters readable, so Disable does not
			// dispose them.
			Assert.IsNull(node.GetMetrics());
			Assert.AreEqual(
				17L,
				metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns));
			Assert.IsNotNull(metrics.Histograms);
		}

		[TestMethod]
		public void ExplicitMetricsReconfigurePreservesNodeBucketIdentity()
		{
			client.DisableMetrics();
			MetricsPolicy originalPolicy = new()
			{
				Exporter = MetricsExporterMode.None,
				LatencyColumns = 3
			};
			client.EnableMetrics(originalPolicy);
			Node node = client.Cluster.Nodes[0];
			NodeMetrics metrics = node.GetMetrics();
			Histograms originalHistograms = metrics.Histograms;
			metrics.BytesInCounter.Increment(SuiteHelpers.ns, 23);

			client.EnableMetrics(new MetricsPolicy(originalPolicy)
			{
				ExportInterval = TimeSpan.FromSeconds(2)
			});

			Assert.AreSame(metrics, node.GetMetrics());
			Assert.AreSame(originalHistograms, metrics.Histograms);
			Assert.AreEqual(
				23L,
				metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns));

			client.EnableMetrics(new MetricsPolicy(originalPolicy)
			{
				LatencyColumns = 5
			});

			Assert.AreSame(metrics, node.GetMetrics());
			Assert.AreNotSame(originalHistograms, metrics.Histograms);
			Assert.AreEqual(
				23L,
				metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns));
			client.DisableMetrics();
		}

		[TestMethod]
		public void ExplicitMetricsReshapeIsEagerAndReplacesOnlyNodeHistograms()
		{
			client.DisableMetrics();
			MetricsPolicy originalPolicy = new()
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1),
				LatencyColumns = 3
			};
			client.EnableMetrics(originalPolicy);

			try
			{
				Cluster cluster = client.Cluster;
				MetricsStore store = cluster.MetricsStore;
				Node node = cluster.Nodes[0];
				Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-eager-reshape");
				client.Put(null, key, new Bin("m", 1));
				client.Get(null, key);
				NodeMetrics metrics = node.GetMetrics();
				Histograms originalHistograms = metrics.Histograms;
				metrics.BytesInCounter.Increment(SuiteHelpers.ns, 29);
				long counted = metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns);
				MetricsSnapshot before = client.GetMetricsSnapshot();
				Assert.AreEqual(2L, before.Cluster.CommandCount);

				client.EnableMetrics(new MetricsPolicy(originalPolicy)
				{
					LatencyColumns = 5
				});

				// No snapshot has been taken since the cutover.
				MetricsHistogramShape shape = store.Settings.Shape;
				Assert.AreEqual(5, shape.Columns);
				MetricsTestState.AssertShape(store, shape);
				Assert.AreSame(metrics, node.GetMetrics());
				Assert.AreNotSame(originalHistograms, metrics.Histograms);
				Assert.IsTrue(metrics.Histograms.Matches(shape));
				Assert.AreEqual(
					counted,
					metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns));

				IReadOnlyList<object> identities =
					MetricsTestState.Identities(store);
				MetricsSnapshot first = client.GetMetricsSnapshot();
				MetricsSnapshot second = client.GetMetricsSnapshot();
				MetricsTestState.AssertSameIdentities(
					identities,
					MetricsTestState.Identities(store));
				long bytesIn = before.Nodes
					.Single(item => item.Name == node.Name)
					.Namespaces.Single(item => item.Name == SuiteHelpers.ns)
					.BytesIn;

				foreach (MetricsSnapshot after in new[] { first, second })
				{
					Assert.AreEqual(5, after.LatencyColumns);
					Assert.AreEqual(2L, after.Cluster.CommandCount);
					CollectionAssert.AreEqual(
						new long[5],
						after.Cluster.Latency.Read.Buckets.ToArray());
					Assert.AreEqual(
						bytesIn,
						after.Nodes.Single(item => item.Name == node.Name)
							.Namespaces.Single(item => item.Name == SuiteHelpers.ns)
							.BytesIn);
				}
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsYamlShapeReloadIsEagerAndReplacesOnlyNodeHistograms()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				  metrics:
				    enabled: true
				    exporter: none
				    latency_columns: 3
				    extended:
				      operational:
				        enabled: true
				""");
			Cluster cluster = scope.Client.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node node = cluster.Nodes[0];
			NodeMetrics metrics = node.GetMetrics();
			Histograms originalHistograms = metrics.Histograms;
			metrics.BytesInCounter.Increment(SuiteHelpers.ns, 37);
			store.AddLatency(
				node,
				"metrics-yaml-reshape",
				Latency.LatencyType.READ,
				1_000_000);
			MetricsHistogramShape previous = store.Settings.Shape;

			scope.RewriteYaml("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				  metrics:
				    enabled: true
				    exporter: none
				    latency_columns: 5
				    extended:
				      operational:
				        enabled: true
				""");

			MetricsHistogramShape shape = store.Settings.Shape;
			Assert.AreNotEqual(previous, shape);
			Assert.AreEqual(5, shape.Columns);
			MetricsTestState.AssertShape(store, shape);
			Assert.AreSame(metrics, node.GetMetrics());
			Assert.AreNotSame(originalHistograms, metrics.Histograms);
			Assert.IsTrue(metrics.Histograms.Matches(shape));
			Assert.AreEqual(
				37L,
				metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns));

			IReadOnlyList<object> identities = MetricsTestState.Identities(store);
			scope.Client.GetMetricsSnapshot();
			MetricsTestState.ReadNodes(store);
			MetricsTestState.AssertSameIdentities(
				identities,
				MetricsTestState.Identities(store));
		}

		[TestMethod]
		public void MetricsReshapePreparationFailureLeavesPublishedStateUntouched()
		{
			client.DisableMetrics();
			MetricsPolicy originalPolicy = new()
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1),
				LatencyColumns = 3,
				Listener = new EmptyMetricsListener()
			};
			client.EnableMetrics(originalPolicy);
			Cluster cluster = client.Cluster;
			MetricsManager manager = GetMetricsManager(cluster);
			FieldInfo starter = typeof(MetricsManager).GetField(
				"ReporterStarter",
				BindingFlags.Instance | BindingFlags.NonPublic);
			FieldInfo factory = typeof(MetricsManager).GetField(
				"WriterFactory",
				BindingFlags.Instance | BindingFlags.NonPublic);
			object originalStarter = starter.GetValue(manager);
			object originalFactory = factory.GetValue(manager);

			try
			{
				MetricsStore store = cluster.MetricsStore;
				Node node = cluster.Nodes[0];
				store.AddLatency(
					node,
					"metrics-prepare-failure",
					Latency.LatencyType.READ,
					1_000_000);
				NodeMetrics metrics = node.GetMetrics();
				Histograms histograms = metrics.Histograms;
				metrics.BytesInCounter.Increment(SuiteHelpers.ns, 31);
				MetricsPolicy policy = cluster.MetricsPolicy;
				MetricsSettings settings = store.Settings;
				MetricsReporter reporter = manager.Reporter;
				MetricsWriter writer = manager.FileWriter;
				IReadOnlyList<object> identities = MetricsTestState.Identities(store);

				void AssertUnchanged()
				{
					Assert.IsTrue(cluster.MetricsEnabled);
					Assert.AreSame(policy, cluster.MetricsPolicy);
					Assert.AreSame(settings, store.Settings);
					Assert.AreSame(reporter, manager.Reporter);
					Assert.AreSame(writer, manager.FileWriter);
					MetricsTestState.AssertSameIdentities(
						identities,
						MetricsTestState.Identities(store));
					Assert.AreEqual(3, store.Settings.Shape.Columns);
					Assert.AreSame(metrics, node.GetMetrics());
					Assert.AreSame(histograms, metrics.Histograms);
					Assert.AreEqual(
						31L,
						metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns));
					Assert.AreEqual(
						1L,
						MetricsTestState.FindNamespace(
							MetricsTestState.ReadNodes(store)[node.Name],
							"metrics-prepare-failure").Latency.Read.Buckets.Sum());
				}

				AssertThrows<InvalidOperationException>(() =>
					client.EnableMetrics(new MetricsPolicy(originalPolicy)
					{
						LatencyColumns = 5,
						Listener = new ThrowingEnableListener()
					}));
				AssertUnchanged();

				starter.SetValue(manager, null);
				MetricsPolicy custom = new(originalPolicy)
				{
					LatencyColumns = 5,
					Exporter = MetricsExporterMode.Custom
				};
				custom.AddExporter(new CountingExporter());
				AssertThrows<NullReferenceException>(() =>
					client.EnableMetrics(custom));
				starter.SetValue(manager, originalStarter);
				AssertUnchanged();

				factory.SetValue(manager, null);
				AssertThrows<NullReferenceException>(() =>
					client.EnableMetrics(new MetricsPolicy(originalPolicy)
					{
						LatencyColumns = 5,
						Exporter = MetricsExporterMode.File,
						ReportDir = Path.Combine(
							Path.GetTempPath(),
							$"unused-{Guid.NewGuid():N}")
					}));
				factory.SetValue(manager, originalFactory);
				AssertUnchanged();
			}
			finally
			{
				starter.SetValue(manager, originalStarter);
				factory.SetValue(manager, originalFactory);
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsDeliveryCommitFailureLeavesStateUnchanged()
		{
			client.DisableMetrics();
			MetricsPolicy originalPolicy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1),
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1),
				LatencyColumns = 3,
				Listener = new EmptyMetricsListener()
			};
			originalPolicy.AddExporter(new CountingExporter());
			client.EnableMetrics(originalPolicy);

			try
			{
				Cluster cluster = client.Cluster;
				MetricsManager manager = GetMetricsManager(cluster);
				MetricsStore store = cluster.MetricsStore;
				Node node = cluster.Nodes[0];
				store.AddLatency(
					node,
					"metrics-commit-failure",
					Latency.LatencyType.READ,
					1_000_000);
				NodeMetrics metrics = node.GetMetrics();
				Histograms histograms = metrics.Histograms;
				metrics.BytesInCounter.Increment(SuiteHelpers.ns, 41);
				MetricsPolicy previousPolicy = cluster.MetricsPolicy;
				MetricsSettings previousConfig = store.Settings;
				MetricsReporter reporter = manager.Reporter;
				Assert.IsNotNull(reporter);
				long[] before = MetricsTestState.FindNamespace(
					MetricsTestState.ReadNodes(store)[node.Name],
					"metrics-commit-failure").Latency.Read.Buckets.ToArray();
				MetricsPolicy candidate = new(previousPolicy)
				{
					LatencyColumns = 5
				};
				candidate.AddExporter(new CountingExporter());
				// A null ReporterStarter makes the reporter start fail before the memory commit.
				FieldInfo starter = typeof(MetricsManager).GetField(
					"ReporterStarter",
					BindingFlags.Instance | BindingFlags.NonPublic);
				object originalStarter = starter.GetValue(manager);
				starter.SetValue(manager, null);

				try
				{
					AssertThrows<NullReferenceException>(() =>
						client.EnableMetrics(candidate));
				}
				finally
				{
					starter.SetValue(manager, originalStarter);
				}

				MetricsSettings restored = store.Settings;
				Assert.AreSame(previousConfig, restored);
				Assert.IsTrue(cluster.MetricsEnabled);
				Assert.AreSame(previousPolicy, cluster.MetricsPolicy);
				// The previous reporter is stopped and started again as a new instance.
				Assert.IsNotNull(manager.Reporter);
				MetricsTestState.AssertShape(store, restored.Shape);
				Assert.AreSame(metrics, node.GetMetrics());
				Assert.AreSame(histograms, metrics.Histograms);
				Assert.AreEqual(
					41L,
					metrics.BytesInCounter.GetCountByNS(SuiteHelpers.ns));

				CollectionAssert.AreEqual(
					before,
					MetricsTestState.FindNamespace(
						MetricsTestState.ReadNodes(store)[node.Name],
						"metrics-commit-failure").Latency.Read.Buckets.ToArray());
				Assert.AreEqual(3, client.GetMetricsSnapshot().LatencyColumns);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsFrozenPullSnapshotsDoNotMutateStore()
		{
			client.DisableMetrics();
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1),
				LatencyColumns = 3
			});
			Cluster cluster = client.Cluster;
			MetricsStore store = cluster.MetricsStore;
			Node node = cluster.Nodes[0];
			store.AddLatency(
				node,
				"metrics-frozen-pull",
				Latency.LatencyType.READ,
				1_000_000);
			client.DisableMetrics();
			IReadOnlyList<object> identities = MetricsTestState.Identities(store);

			MetricsSnapshot first = client.GetMetricsSnapshot();
			MetricsSnapshot second = client.GetMetricsSnapshot();

			MetricsTestState.AssertSameIdentities(
				identities,
				MetricsTestState.Identities(store));
			Assert.AreSame(first.File, second.File);
			Assert.AreEqual(first.LatencyColumns, second.LatencyColumns);
			Assert.AreEqual(first.NodesDeparted.Count, second.NodesDeparted.Count);
			NodeMetricsSnapshot firstNode = first.NodesDeparted
				.Concat(first.Nodes)
				.Single(item => item.Name == node.Name);
			NodeMetricsSnapshot secondNode = second.NodesDeparted
				.Concat(second.Nodes)
				.Single(item => item.Name == node.Name);
			Assert.AreEqual(
				firstNode.Namespaces.Count,
				secondNode.Namespaces.Count);
		}

		private static MetricsManager GetMetricsManager(Cluster cluster)
		{
			FieldInfo field = typeof(Cluster).GetField(
				"metricsManager",
				BindingFlags.Instance | BindingFlags.NonPublic);
			return (MetricsManager)field.GetValue(cluster);
		}

		[TestMethod]
		public void PublicNodeMetricsMutationsFeedSnapshotsAndFileOutput()
		{
			client.DisableMetrics();
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-public-{Guid.NewGuid():N}");
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				LatencyColumns = 3
			});

			try
			{
				Node node = client.Cluster.Nodes[0];
				NodeMetrics metrics = node.GetMetrics();
				const string bytesNamespace = "metrics-bytes-only";
				const string latencyNamespace = "metrics-latency-only";
				const string counterNamespace = "metrics-counter-only";
				metrics.BytesInCounter.Increment(bytesNamespace, 31);
				metrics.BytesOutCounter.Increment(bytesNamespace, 37);
				metrics.AddLatency(
					latencyNamespace,
					Latency.LatencyType.READ,
					1);
				node.AddError(counterNamespace);

				MetricsSnapshot snapshot = client.GetMetricsSnapshot();
				NodeMetricsSnapshot operational = snapshot.Nodes.Single(
					current => current.Name == node.Name);
				NamespaceMetricsSnapshot bytes = operational.Namespaces.Single(
					current => current.Name == bytesNamespace);
				NamespaceMetricsSnapshot latency = operational.Namespaces.Single(
					current => current.Name == latencyNamespace);
				Assert.AreEqual(31L, bytes.BytesIn);
				Assert.AreEqual(37L, bytes.BytesOut);
				Assert.AreEqual(1L, latency.Latency.Read.Buckets.Sum());

				Assert.AreEqual(1L, node.GetErrorCountByNS(counterNamespace));

				using MetricsWriter writer = new(reportDir);
				writer.Export(snapshot);
				string output = File.ReadAllText(
					Directory.GetFiles(reportDir, "metrics-*.log").Single());
				// The namespace rows follow the latency histograms (as in the released file).
				StringAssert.Contains(output, latencyNamespace);
				Assert.IsFalse(output.Contains(bytesNamespace));
				Assert.IsFalse(output.Contains(counterNamespace));
			}
			finally
			{
				client.DisableMetrics();
				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsReporterSuspendsAfterThreeFailures()
		{
			RecoveringExporter exporter = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromMilliseconds(20)
			};
			policy.AddExporter(exporter);

			client.EnableMetrics(policy);

			try
			{
				Assert.IsTrue(exporter.Recovered.Wait(TimeSpan.FromSeconds(5)));
				Assert.AreEqual(4, exporter.Count);
			}
			finally
			{
				client.DisableMetrics();
			}

			Assert.AreEqual(5, exporter.Count);
		}

		[TestMethod]
		public void MetricsReporterExplicitEnableResetsSuspension()
		{
			RecoveringExporter exporter = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromMilliseconds(250)
			};
			policy.AddExporter(exporter);
			client.EnableMetrics(policy);

			try
			{
				Assert.IsTrue(SpinWait.SpinUntil(
					() => exporter.Count >= 3,
					TimeSpan.FromSeconds(5)));

				client.EnableMetrics(policy);

				Assert.IsTrue(
					exporter.Recovered.Wait(TimeSpan.FromMilliseconds(700)),
					"Explicit activation should clear the prior failure state.");
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsExporterSuspendedRetriesOnEveryTenthInterval()
		{
			MetricsSnapshot snapshot = client.GetMetricsSnapshot();
			ScriptedExporter failing = new(cycle => cycle >= 21 && cycle <= 23);
			ScriptedExporter healthy = new(_ => false);
			MetricsManager.ExporterSlot failingSlot = new(failing);
			MetricsManager.ExporterSlot healthySlot = new(healthy);

			for (int cycle = 1; cycle <= 60; cycle++)
			{
				failing.Cycle = cycle;
				healthy.Cycle = cycle;
				failingSlot.Export(snapshot, false);
				healthySlot.Export(snapshot, false);

				if (cycle == 25)
				{
					// A final export is not skipped and does not change the suspension.
					failing.Cycle = -1;
					Assert.IsTrue(failingSlot.Export(snapshot, true));
				}
			}

			int[] expected = Enumerable.Range(1, 23)
				.Append(-1)
				.Concat(Enumerable.Range(33, 28))
				.ToArray();
			CollectionAssert.AreEqual(expected, failing.Calls.ToArray());
			CollectionAssert.AreEqual(
				Enumerable.Range(1, 60).ToArray(),
				healthy.Calls.ToArray());
		}

		[TestMethod]
		public void MetricsExporterFailedRetrySuspendsAgainAtOnce()
		{
			MetricsSnapshot snapshot = client.GetMetricsSnapshot();
			ScriptedExporter failing = new(cycle => cycle >= 21 && cycle <= 53);
			MetricsManager.ExporterSlot slot = new(failing);

			for (int cycle = 1; cycle <= 63; cycle++)
			{
				failing.Cycle = cycle;
				slot.Export(snapshot, false);
			}

			int[] expected = Enumerable.Range(1, 23)
				.Concat(new[] { 33, 43, 53, 63 })
				.ToArray();
			CollectionAssert.AreEqual(expected, failing.Calls.ToArray());
		}

		[TestMethod]
		public void MetricsDepartedNodesStayPendingWhileAnExporterIsSuspended()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			Node node = scope.Client.Cluster.Nodes[0];
			string name = node.Name;
			DepartureRecorder working = new();
			DepartureRecorder suspended = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, suspended));
			RemoveNode(scope.Client.Cluster, node);
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			for (int cycle = 1; cycle <= 30; cycle++)
			{
				suspended.Fail = cycle < 6;
				driver.Run(1, working, suspended);
			}

			// Each exporter gets a departed node once. The suspended exporter holds the entry
			// for itself, so the working exporter gets no repeat while it waits.
			CollectionAssert.AreEqual(new[] { 1 }, working.CyclesWith(name));
			DepartureCall recovered = suspended.Calls.First(call => call.Succeeded);
			Assert.IsTrue(recovered.Cycle >= 7);
			CollectionAssert.Contains(recovered.Names, name);
		}

		[TestMethod]
		public void MetricsSuspendedExporterGetsDepartedEntryAfterRetrySucceeds()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			Node node = scope.Client.Cluster.Nodes[0];
			string name = node.Name;
			DepartureRecorder working = new();
			DepartureRecorder suspended = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, suspended));
			RemoveNode(scope.Client.Cluster, node);
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			for (int cycle = 1; cycle <= 30; cycle++)
			{
				suspended.Fail = cycle < 6;
				driver.Run(1, working, suspended);
			}

			CollectionAssert.Contains(suspended.Calls[0].Names, name);
			DepartureCall recovered = suspended.Calls.First(call => call.Succeeded);
			CollectionAssert.Contains(recovered.Names, name);
			Assert.IsFalse(
				suspended.Calls.Any(call => call.Cycle > recovered.Cycle && call.Names.Contains(name)));
		}

		[TestMethod]
		public void MetricsDepartedEntryLeavesSharedSetAfterEveryTargetHadIt()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			Node node = scope.Client.Cluster.Nodes[0];
			string name = node.Name;
			DepartureRecorder working = new();
			DepartureRecorder second = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, second));
			RemoveNode(scope.Client.Cluster, node);
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			// Only the working exporter succeeded, so the entry stays in the shared set.
			driver.Run(1, working, second);
			Assert.IsTrue(store.CaptureDepartures().Nodes.Any(item => item.Name == name));
			Assert.IsTrue(
				scope.Client.GetMetricsSnapshot().NodesDeparted.Any(item => item.Name == name));

			second.Fail = false;
			driver.Run(1, working, second);
			Assert.IsFalse(store.CaptureDepartures().Nodes.Any(item => item.Name == name));
			Assert.IsFalse(
				scope.Client.GetMetricsSnapshot().NodesDeparted.Any(item => item.Name == name));
			CollectionAssert.AreEqual(new[] { 1, 2 }, second.CyclesWith(name));
		}

		[TestMethod]
		public void MetricsExporterAddedWhileEntriesArePendingGetsAllOfThemOnce()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder working = new();
			DepartureRecorder failing = new() { Fail = true };
			DepartureRecorder added = new();
			scope.Client.EnableMetrics(CustomPolicy(working, failing));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			Depart(store, "O4-A");
			Depart(store, "O4-B");
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			driver.Run(1, working, failing);
			CollectionAssert.AreEquivalent(new[] { "O4-A", "O4-B" }, working.Calls[0].Names);

			scope.Client.EnableMetrics(CustomPolicy(working, failing, added));
			driver.Run(1, working, failing, added);

			CollectionAssert.AreEquivalent(new[] { "O4-A", "O4-B" }, added.Calls.Single().Names);
			Assert.AreEqual(0, working.Calls[1].Names.Length, "The working exporter got a repeat.");
			Assert.AreEqual(1, working.Lines("O4-A"));
			Assert.AreEqual(1, working.Lines("O4-B"));
		}

		[TestMethod]
		public void MetricsExporterThatLeavesTheTargetsDoesNotHoldEntries()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder working = new();
			DepartureRecorder failing = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, failing));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			Depart(store, "O5-A");
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			driver.Run(1, working, failing);
			CollectionAssert.AreEqual(new[] { "O5-A" }, working.Calls[0].Names);

			scope.Client.EnableMetrics(CustomPolicy(working));
			driver.Run(1, working);

			Assert.AreEqual(0, working.Calls[1].Names.Length, "The working exporter got a repeat.");
			Assert.AreEqual(0, store.CaptureDepartures().Nodes.Count);
		}

		[TestMethod]
		public void MetricsHiddenDepartedEntryStaysPendingUntilVisible()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			Node node = scope.Client.Cluster.Nodes[0];
			string name = node.Name;
			DepartureRecorder exporter = new();
			scope.Client.EnableMetrics(CustomPolicy(exporter));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			// The node is still in the node array, so its departed entry is hidden.
			store.GetOrAddNode(name);
			store.RetireNode(MetricsTestState.Runtime(name));
			driver.Run(1, exporter);
			Assert.AreEqual(0, exporter.Offered(name));
			Assert.IsTrue(
				store.CaptureDepartures().Nodes.Any(item => item.Name == name),
				"The hidden entry must stay pending.");

			RemoveNode(scope.Client.Cluster, node);
			driver.Run(1, exporter);
			Assert.AreEqual(1, exporter.Lines(name));
		}

		[TestMethod]
		public void MetricsHiddenDepartedEntryOfRejoinedNodeIsRemoved()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			Node node = scope.Client.Cluster.Nodes[0];
			string name = node.Name;
			DepartureRecorder exporter = new();
			scope.Client.EnableMetrics(CustomPolicy(exporter));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			store.GetOrAddNode(name).AddOpened();
			long opened = MetricsTestState.ReadNodes(store)[name].Connections.Opened;
			store.RetireNode(MetricsTestState.Runtime(name));
			driver.Run(1, exporter);
			Assert.AreEqual(0, exporter.Offered(name));

			store.GetOrAddNode(name);
			Assert.IsFalse(store.CaptureDepartures().Nodes.Any(item => item.Name == name));
			driver.Run(1, exporter);

			Assert.AreEqual(0, exporter.Offered(name));
			Assert.AreEqual(opened, MetricsTestState.ReadNodes(store)[name].Connections.Opened);
		}

		[TestMethod]
		public void MetricsFinalExportOnDisableSendsPendingEntriesOnceToEachExporter()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder working = new();
			DepartureRecorder suspended = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, suspended));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			Depart(store, "O8-A");
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			// The suspended exporter failed 3 times and is skipped in the 4th cycle.
			driver.Run(4, working, suspended);
			Assert.AreEqual(1, working.Lines("O8-A"));
			Assert.AreEqual(0, suspended.Lines("O8-A"));

			suspended.Fail = false;
			working.Cycle = 99;
			suspended.Cycle = 99;
			scope.Client.DisableMetrics();

			Assert.AreEqual(1, working.Lines("O8-A"));
			Assert.AreEqual(1, suspended.Lines("O8-A"));
		}

		[TestMethod]
		public void MetricsRejoinRemovesPendingEntryForEveryExporter()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder working = new();
			DepartureRecorder suspended = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, suspended));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			// Three failures suspend the exporter before the node leaves.
			driver.Run(3, working, suspended);
			Depart(store, "O9-A");
			driver.Run(1, working, suspended);
			Assert.AreEqual(1, working.Lines("O9-A"));

			store.GetOrAddNode("O9-A");
			Assert.AreEqual(0, store.CaptureDepartures().Nodes.Count);

			// The suspended exporter recovers on its retry in cycle 13.
			suspended.Fail = false;
			driver.Run(9, working, suspended);

			Assert.IsTrue(suspended.Calls.Any(call => call.Succeeded));
			Assert.AreEqual(0, suspended.Offered("O9-A"));
			Assert.AreEqual(1, working.Lines("O9-A"));
		}

		[TestMethod]
		public void MetricsSecondDepartureOfSameNameReachesEveryExporterOnce()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder working = new();
			DepartureRecorder suspended = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, suspended));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			driver.Run(3, working, suspended);
			Depart(store, "O10-A");
			driver.Run(1, working, suspended);
			store.GetOrAddNode("O10-A");
			suspended.Fail = false;
			driver.Run(9, working, suspended);
			Assert.AreEqual(1, working.Lines("O10-A"));
			Assert.AreEqual(0, suspended.Offered("O10-A"));

			// A second failure window: three failures suspend the exporter again, and then
			// the same name leaves a second time.
			suspended.Fail = true;
			driver.Run(3, working, suspended);
			Depart(store, "O10-A");
			driver.Run(9, working, suspended);
			suspended.Fail = false;
			driver.Run(5, working, suspended);

			Assert.AreEqual(2, working.Lines("O10-A"));
			Assert.AreEqual(1, suspended.Lines("O10-A"));
			Assert.AreEqual(1, suspended.Offered("O10-A"));
		}

		[TestMethod]
		public void MetricsExporterThatLeavesAndReturnsKeepsItsProgress()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder working = new();
			DepartureRecorder failing = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, failing));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			Depart(store, "O11-A");
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			driver.Run(1, working, failing);
			CollectionAssert.AreEqual(new[] { "O11-A" }, working.Calls[0].Names);

			scope.Client.EnableMetrics(CustomPolicy(working));
			scope.Client.EnableMetrics(CustomPolicy(working, failing));
			failing.Fail = false;
			driver.Run(1, working, failing);

			Assert.AreEqual(1, failing.Lines("O11-A"));
			Assert.AreEqual(1, working.Lines("O11-A"));
			Assert.AreEqual(0, working.Calls[1].Names.Length, "The working exporter got a repeat.");
		}

		[TestMethod]
		public void MetricsDepartureTruncationFlagIsPerExporter()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder working = new();
			DepartureRecorder failing = new() { Fail = true };
			scope.Client.EnableMetrics(CustomPolicy(working, failing));
			MetricsStore store = scope.Client.Cluster.MetricsStore;

			for (int i = 0; i < 257; i++)
			{
				Depart(store, "O12-N" + i);
			}
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			driver.Run(1, working, failing);
			Assert.AreEqual(256, working.Calls[0].Names.Length);
			Assert.IsTrue(working.Calls[0].Truncated);

			driver.Run(1, working, failing);
			Assert.AreEqual(0, working.Calls[1].Names.Length);
			Assert.IsFalse(working.Calls[1].Truncated);

			failing.Fail = false;
			driver.Run(1, working, failing);
			DepartureCall late = failing.Calls[2];
			Assert.AreEqual(256, late.Names.Length);
			Assert.IsTrue(late.Succeeded);
			Assert.IsTrue(late.Truncated);
			Assert.AreEqual(0, working.Calls[2].Names.Length);
			Assert.IsFalse(working.Calls[2].Truncated);
		}

		[TestMethod]
		public void MetricsDepartedEntriesStayPendingWithZeroTargets()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder exporter = new();
			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				ExportInterval = TimeSpan.FromHours(1)
			});
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			Depart(store, "O13-A");
			CycleDriver driver = new(GetMetricsManager(scope.Client.Cluster));

			driver.Run(3);
			Assert.IsTrue(
				scope.Client.GetMetricsSnapshot().NodesDeparted.Any(item => item.Name == "O13-A"));

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			});
			driver.Run(3);
			Assert.IsTrue(
				scope.Client.GetMetricsSnapshot().NodesDeparted.Any(item => item.Name == "O13-A"));

			scope.Client.EnableMetrics(CustomPolicy(exporter));
			driver.Run(2, exporter);
			Assert.AreEqual(1, exporter.Lines("O13-A"));
			Assert.AreEqual(0, store.CaptureDepartures().Nodes.Count);
		}

		[TestMethod]
		public void MetricsFileWriterTargetWritesDepartedLineOnce()
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-o14-{Guid.NewGuid():N}");
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder failing = new() { Fail = true };
			MetricsPolicy policy = OmittedExporterPolicy(failing);
			policy.SetReportDir(reportDir);

			try
			{
				scope.Client.EnableMetrics(policy);
				MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
				Assert.IsNotNull(manager.FileWriter);
				Depart(scope.Client.Cluster.MetricsStore, "O14-A");
				CycleDriver driver = new(manager);

				driver.Run(5, failing);

				Assert.AreEqual(1, CountDepartedLines(reportDir, "O14-A"));
			}
			finally
			{
				scope.Client.DisableMetrics();

				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsFileWriterRebuiltByShapeReloadDoesNotRepeatDepartedLine()
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-o18-{Guid.NewGuid():N}");
			using ConfigClientScope scope = CreateDepartureScope();
			DepartureRecorder failing = new() { Fail = true };
			MetricsPolicy policy = OmittedExporterPolicy(failing);
			policy.SetReportDir(reportDir);

			try
			{
				scope.Client.EnableMetrics(policy);
				MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
				MetricsWriter first = manager.FileWriter;
				Assert.IsNotNull(first);
				Depart(scope.Client.Cluster.MetricsStore, "O18-A");
				CycleDriver driver = new(manager);

				driver.Run(2, failing);
				Assert.AreEqual(1, CountDepartedLines(reportDir, "O18-A"));

				// A new latency shift makes the delivery build a new file writer.
				MetricsPolicy reshaped = OmittedExporterPolicy(failing);
				reshaped.SetReportDir(reportDir);
				reshaped.LatencyShift = 2;
				scope.Client.EnableMetrics(reshaped);
				Assert.IsNotNull(manager.FileWriter);
				Assert.AreNotSame(first, manager.FileWriter);

				driver.Run(2, failing);
				Assert.AreEqual(1, CountDepartedLines(reportDir, "O18-A"));
			}
			finally
			{
				scope.Client.DisableMetrics();

				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsSnapshotForExporterFiltersDeparturesAndKeepsOtherMembers()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			scope.Client.EnableMetrics(CustomPolicy(new DepartureRecorder()));
			MetricsStore store = scope.Client.Cluster.MetricsStore;
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			object keyA = new();
			object keyB = new();
			Depart(store, "O15-A");
			Depart(store, "O15-B");

			MetricsSnapshot first = manager.BuildSnapshot(null, true);
			Assert.AreEqual(2, first.NodesDeparted.Count);
			Assert.AreSame(first, first.ForExporter(keyA), "Nothing is filtered.");

			store.MarkDeparturesDelivered(keyA, first.Departures);
			Depart(store, "O15-C");
			MetricsSnapshot second = manager.BuildSnapshot(null, true);
			Assert.AreEqual(3, second.NodesDeparted.Count);
			Assert.AreSame(second, second.ForExporter(keyB), "Nothing is filtered for this key.");

			MetricsSnapshot view = second.ForExporter(keyA);
			Assert.AreNotSame(second, view);
			CollectionAssert.AreEqual(
				new[] { "O15-C" },
				view.NodesDeparted.Select(item => item.Name).ToArray());
			Assert.AreSame(second.Nodes, view.Nodes);
			Assert.AreSame(second.Cluster, view.Cluster);
			Assert.AreSame(second.Usage, view.Usage);
			Assert.AreSame(second.Labels, view.Labels);
			Assert.AreSame(second.File, view.File);
			Assert.AreSame(second.FileNodes, view.FileNodes);
			Assert.AreEqual(second.Timestamp, view.Timestamp);
			Assert.AreEqual(second.NodesDepartedPossiblyTruncated, view.NodesDepartedPossiblyTruncated);

			store.MarkDeparturesDelivered(keyA, second.Departures);
			MetricsSnapshot third = manager.BuildSnapshot(null, true);
			Assert.AreEqual(0, third.ForExporter(keyA).NodesDeparted.Count);
			Assert.AreEqual(3, third.ForExporter(keyB).NodesDeparted.Count);
		}

		private const string QuietYaml = """
			version: 1.2.0
			dynamic:
			  client:
			    tend_interval: 5000
			""";

		private const string DisabledYaml = """
			version: 1.2.0
			dynamic:
			  client:
			    tend_interval: 5000
			  metrics:
			    enabled: false
			""";

		private const string SwitchlessYaml = """
			version: 1.2.0
			dynamic:
			  client:
			    tend_interval: 5000
			  metrics:
			    latency_shift: 2
			""";

		private const string NestedOnlyYaml = """
			version: 1.2.0
			dynamic:
			  client:
			    tend_interval: 5000
			  metrics:
			    extended:
			      operational:
			        enabled: true
			""";

		private const string OwnedOnYaml = """
			version: 1.2.0
			dynamic:
			  client:
			    tend_interval: 5000
			  metrics:
			    enabled: true
			    exporter: none
			    export_interval: 1h
			""";

		private const string OwnedOffYaml = """
			version: 1.2.0
			dynamic:
			  client:
			    tend_interval: 5000
			  metrics:
			    enabled: false
			    exporter: none
			    export_interval: 1h
			""";

		private const string LegacyOnYaml = """
			version: 1.2.0
			dynamic:
			  client:
			    tend_interval: 5000
			  metrics:
			    enable: true
			    exporter: none
			    latency_shift: 2
			    labels:
			      region: us-west
			""";

		[TestMethod]
		public void ConfigLegacyEnableTrueKeepsOverlayOfEnableMetrics()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(LegacyOnYaml);
			CountingMetricsListener listener = new();

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Listener = listener,
				Exporter = MetricsExporterMode.None
			});

			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			Assert.AreEqual(1, listener.EnableCount);
			Assert.AreEqual(2, scope.Client.Cluster.MetricsPolicy.LatencyShift);
			Assert.AreEqual("us-west", scope.Client.Cluster.MetricsPolicy.labels["region"]);
		}

		[TestMethod]
		public void ConfigIgnoresEnableMetricsWhenEnabledTrue()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(OwnedOnYaml);
			CountingMetricsListener listener = new();

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Listener = listener,
				Exporter = MetricsExporterMode.None
			});

			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			Assert.AreEqual(0, listener.EnableCount);
			Assert.AreNotSame(listener, scope.Client.Cluster.MetricsPolicy.Listener);
		}

		[TestMethod]
		public void ConfigIgnoresEnableMetricsWhenEnabledFalse()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(OwnedOffYaml);
			CountingMetricsListener listener = new();

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Listener = listener,
				Exporter = MetricsExporterMode.None
			});

			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
			Assert.AreEqual(0, listener.EnableCount);
		}

		[TestMethod]
		public void ConfigIgnoresDisableMetricsWhenEnabledTrue()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(OwnedOnYaml);

			scope.Client.DisableMetrics();

			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void ConfigNestedKeysOnlySectionOwnsState()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(NestedOnlyYaml);
			CountingMetricsListener listener = new();

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Listener = listener,
				Exporter = MetricsExporterMode.None
			});

			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
			Assert.AreEqual(0, listener.EnableCount);
		}

		[TestMethod]
		public void MetricsReloadAddingSectionWithoutSwitchTurnsApiMetricsOff()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			CountingExporter exporter = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};
			policy.AddExporter(exporter);
			scope.Client.EnableMetrics(policy);

			scope.RewriteYaml(SwitchlessYaml);

			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
			Assert.AreEqual(2, scope.Client.Cluster.MetricsPolicy.LatencyShift);
			Assert.AreEqual(1, exporter.Count);
		}

		[TestMethod]
		public void MetricsReloadChangingEnabledAppliesFileState()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(OwnedOnYaml);
			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);

			scope.RewriteYaml(OwnedOffYaml);
			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);

			scope.RewriteYaml(OwnedOnYaml);
			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);

			scope.RewriteYaml(SwitchlessYaml);
			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void MetricsReloadRemovingOwnedSectionTurnsMetricsOffAndFreesApi()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			MetricsPolicy basePolicy = scope.Client.Cluster.MetricsPolicy;
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-owned-{Guid.NewGuid():N}");

			scope.RewriteYaml(OwnedOnFileYaml(reportDir));
			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			int before = recorder.WriteCount;

			scope.RewriteYaml(QuietYaml);

			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
			Assert.AreEqual(before + 1, recorder.WriteCount);
			AssertPolicyMatches(basePolicy, scope.Client.Cluster.MetricsPolicy);

			MetricsPolicy apiPolicy = new()
			{
				Exporter = MetricsExporterMode.None
			};
			scope.Client.EnableMetrics(apiPolicy);
			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			scope.Client.DisableMetrics();
			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void ConfigLegacyEnableTrueRefusesDisableMetrics()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(LegacyOnYaml);

			scope.Client.DisableMetrics();

			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void MetricsExplicitEnableWithoutSectionSurvivesReloadWithoutSection()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None
			});

			scope.RewriteYaml(QuietYamlWithTend(4500));

			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void ConfigOwnedSectionLogsWarningForIgnoredCalls()
		{
			List<string> warnings = new();
			int testThreadId = Environment.CurrentManagedThreadId;
			Log.SetLevel(Log.Level.WARN);
			Log.SetCallback((level, message) =>
			{
				if (level == Log.Level.WARN &&
					Environment.CurrentManagedThreadId == testThreadId)
				{
					warnings.Add(message);
				}
			});

			try
			{
				using (ConfigClientScope owned = ConfigClientScope.Create(OwnedOnYaml))
				{
					owned.Client.DisableMetrics();
				}

				using ConfigClientScope switchless =
					ConfigClientScope.Create(SwitchlessYaml);
				switchless.Client.EnableMetrics(new MetricsPolicy
				{
					Exporter = MetricsExporterMode.None
				});
			}
			finally
			{
				Log.SetCallback(null);
				Log.SetLevel(Log.Level.INFO);
			}

			Assert.AreEqual(2, warnings.Count);
			Assert.IsTrue(warnings.All(message => message.Contains("ignored")));
		}

		[TestMethod]
		public void MetricsReloadRemovingLegacyEnableSectionKeepsState()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(LegacyOnYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			MetricsPolicy basePolicy = new();

			scope.RewriteYaml(QuietYaml);

			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			AssertPolicyMatches(basePolicy, scope.Client.Cluster.MetricsPolicy);
			scope.Client.DisableMetrics();
			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void MetricsInitialLoadSectionWithoutSwitchStartsOff()
		{
			using (ConfigClientScope good =
				ConfigClientScope.Create(ConfigTestHelpers.GoodConfigYaml))
			{
				Assert.IsFalse(good.Client.Cluster.MetricsEnabled);
				Assert.AreEqual(2, good.Client.Cluster.MetricsPolicy.LatencyShift);
			}

			using ConfigClientScope switchless =
				ConfigClientScope.Create(SwitchlessYaml);
			Assert.IsFalse(switchless.Client.Cluster.MetricsEnabled);
			Assert.AreEqual(2, switchless.Client.Cluster.MetricsPolicy.LatencyShift);
		}

		private static string OwnedOnFileYaml(string reportDir)
		{
			return $"""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 5000
				  metrics:
				    enabled: true
				    exporter: file
				    report_dir: "{reportDir}"
				    export_interval: 1h
				""";
		}

		private static string QuietYamlWithTend(int tendInterval)
		{
			return $"""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: {tendInterval}
				""";
		}

		private static void AssertPolicyMatches(MetricsPolicy expected, MetricsPolicy actual)
		{
			Assert.AreEqual(expected.ResolveExporterMode(), actual.ResolveExporterMode());
			Assert.AreEqual(expected.ReportDir, actual.ReportDir);
			Assert.AreEqual(expected.ReportSizeLimit, actual.ReportSizeLimit);
			Assert.AreEqual(expected.ExportInterval, actual.ExportInterval);
			Assert.AreEqual(expected.LatencyUnit, actual.LatencyUnit);
			Assert.AreEqual(expected.LatencyColumns, actual.LatencyColumns);
			Assert.AreEqual(expected.LatencyShift, actual.LatencyShift);
			Assert.AreEqual(expected.OperationalEnabled, actual.OperationalEnabled);
			Assert.AreEqual(expected.UsageEnabled, actual.UsageEnabled);
			Assert.AreSame(expected.Listener, actual.Listener);
			CollectionAssert.AreEqual(
				expected.Exporters.ToArray(),
				actual.Exporters.ToArray());
		}

		private static MetricsPolicy OmittedExporterPolicy(params IMetricsExporter[] exporters)
		{
			MetricsPolicy policy = new()
			{
				ExportInterval = TimeSpan.FromHours(1)
			};

			foreach (IMetricsExporter exporter in exporters)
			{
				policy.AddExporter(exporter);
			}
			return policy;
		}

		private static string ReportDirYaml(string reportDirLine, string exporterLine = "")
		{
			return $"""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 5000
				  metrics:
				    enabled: true
				    export_interval: 1h
				    {reportDirLine}
				    {exporterLine}
				""";
		}

		private static IMetricsExporter[] Targets(MetricsManager manager)
		{
			FieldInfo field = typeof(MetricsManager).GetField(
				"slots",
				BindingFlags.Instance | BindingFlags.NonPublic);
			return ((MetricsManager.ExporterSlot[])field.GetValue(manager))
				.Select(slot => slot.Exporter)
				.ToArray();
		}

		[TestMethod]
		public void MetricsExporterOmittedWithoutExplicitReportDirRunsRegisteredOnly()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			CountingExporter exporter = new();

			scope.Client.EnableMetrics(OmittedExporterPolicy(exporter));

			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
			Assert.AreEqual(0, recorder.Dirs.Count);
		}

		[TestMethod]
		public void MetricsYamlReportDirWithRegisteredExportersAlsoWritesFile()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-x5-yaml-{Guid.NewGuid():N}");
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			CountingExporter exporter = new();

			try
			{
				scope.Client.EnableMetrics(OmittedExporterPolicy(exporter));
				scope.RewriteYaml(ReportDirYaml($"report_dir: \"{reportDir}\""));

				IMetricsExporter[] targets = Targets(manager);
				Assert.AreEqual(2, targets.Length);
				Assert.AreSame(exporter, targets[0]);
				Assert.IsInstanceOfType<MetricsWriter>(targets[1]);
				Assert.AreSame(manager.FileWriter, targets[1]);

				// The configuration file keeps metrics on, so a reload turns them off.
				scope.RewriteYaml(DisabledYaml);

				StringAssert.Contains(
					File.ReadAllText(
						Directory.GetFiles(reportDir, "metrics-*.log").Single()),
					" header(2) ");
			}
			finally
			{
				scope.Client.DisableMetrics();

				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsSetReportDirWithRegisteredExportersAlsoWritesFile()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-x5-code-{Guid.NewGuid():N}");
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			CountingExporter exporter = new();
			MetricsPolicy policy = OmittedExporterPolicy(exporter);
			policy.SetReportDir(reportDir);

			try
			{
				scope.Client.EnableMetrics(policy);

				IMetricsExporter[] targets = Targets(manager);
				Assert.AreEqual(2, targets.Length);
				Assert.AreSame(exporter, targets[0]);
				Assert.IsInstanceOfType<MetricsWriter>(targets[1]);

				scope.Client.DisableMetrics();

				StringAssert.Contains(
					File.ReadAllText(
						Directory.GetFiles(reportDir, "metrics-*.log").Single()),
					" header(2) ");
			}
			finally
			{
				scope.Client.DisableMetrics();

				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsExporterOmittedWithoutExportersKeepsFileDefault()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;

			scope.Client.EnableMetrics(OmittedExporterPolicy());

			IMetricsExporter[] targets = Targets(manager);
			Assert.AreEqual(1, targets.Length);
			Assert.IsInstanceOfType<MetricsWriter>(targets[0]);
			CollectionAssert.AreEqual(new[] { "." }, recorder.Dirs);
		}

		[TestMethod]
		public void MetricsExplicitEmptyReportDirInstallsNoWriter()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			CountingExporter exporter = new();
			MetricsPolicy policy = OmittedExporterPolicy(exporter);
			policy.SetReportDir("");

			scope.Client.EnableMetrics(policy);
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));

			scope.RewriteYaml(ReportDirYaml("report_dir: \"\""));
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
			Assert.AreEqual(0, recorder.Dirs.Count);
		}

		[TestMethod]
		public void MetricsReloadChangingReportDirExplicitnessRebuildsDelivery()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			CountingExporter exporter = new();

			scope.Client.EnableMetrics(OmittedExporterPolicy(exporter));
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));

			// The same ReportDir value, but explicit now: the writer joins the targets.
			scope.RewriteYaml(ReportDirYaml("report_dir: \".\""));
			IMetricsExporter[] added = Targets(manager);
			Assert.AreEqual(2, added.Length);
			Assert.IsInstanceOfType<MetricsWriter>(added[1]);
			CollectionAssert.AreEqual(new[] { "." }, recorder.Dirs);
			MetricsWriter writer = (MetricsWriter)added[1];

			// The base policy did not set the directory, so the writer closes.
			scope.RewriteYaml(ReportDirYaml(""));
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
			Assert.IsNull(manager.FileWriter);
			MetricsSnapshot snapshot = scope.Client.GetMetricsSnapshot();
			AssertThrows<ObjectDisposedException>(() => writer.Export(snapshot));
		}

		[TestMethod]
		public void MetricsReportDirExplicitFlagFollowsCopyYamlAndSetters()
		{
			MetricsPolicy fresh = new();
			Assert.IsFalse(fresh.ReportDirExplicit);
			Assert.IsTrue(fresh.ExporterOmitted);

			MetricsPolicy setter = new();
			setter.SetReportDir(".");
			Assert.IsTrue(setter.ReportDirExplicit);

			MetricsPolicy assigned = new() { ReportDir = "elsewhere" };
			Assert.IsTrue(assigned.ReportDirExplicit);
			MetricsPolicy emptied = new() { ReportDir = "" };
			Assert.IsTrue(emptied.ReportDirExplicit);

			Assert.IsTrue(new MetricsPolicy(setter).ReportDirExplicit);
			Assert.IsFalse(new MetricsPolicy(fresh).ReportDirExplicit);
			Assert.IsFalse(new MetricsPolicy { Exporter = MetricsExporterMode.None }.ExporterOmitted);

			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				ExportInterval = TimeSpan.FromHours(1)
			});

			scope.RewriteYaml(ReportDirYaml("report_dir: \".\"", "exporter: none"));
			Assert.IsTrue(scope.Client.Cluster.MetricsPolicy.ReportDirExplicit);
			Assert.IsTrue(new MetricsPolicy(scope.Client.Cluster.MetricsPolicy).ReportDirExplicit);

			scope.RewriteYaml(ReportDirYaml("", "exporter: none"));
			Assert.IsFalse(scope.Client.Cluster.MetricsPolicy.ReportDirExplicit);
		}

		[TestMethod]
		public void MetricsExporterExplicitModesKeepTheirTargets()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			CountingExporter exporter = new();

			foreach (MetricsExporterMode mode in new[]
			{
				MetricsExporterMode.File,
				MetricsExporterMode.Custom,
				MetricsExporterMode.None
			})
			{
				MetricsPolicy policy = OmittedExporterPolicy(exporter);
				policy.SetReportDir("explicit-dir");
				policy.SetExporter(mode);

				scope.Client.EnableMetrics(policy);

				IMetricsExporter[] targets = Targets(manager);

				switch (mode)
				{
					case MetricsExporterMode.File:
						Assert.AreEqual(1, targets.Length);
						Assert.IsInstanceOfType<MetricsWriter>(targets[0]);
						break;

					case MetricsExporterMode.Custom:
						CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, targets);
						break;

					default:
						Assert.AreEqual(0, targets.Length);
						break;
				}
			}
		}

		[TestMethod]
		public void MetricsReporterUsesDeterministicFixedDelayScheduling()
		{
			ManualMetricsClock clock = new();
			DeterministicExporter first = new();
			DeterministicExporter current = first;
			MetricsReporter reporter = new(
				TimeSpan.FromMilliseconds(100),
				() =>
				{
					current.Export(client.GetMetricsSnapshot());
					current.Acknowledged++;
				},
				clock);

			reporter.Start();
			try
			{
				int waitVersion = clock.WaitFor(100, 0);

				clock.Advance(99);
				waitVersion = clock.WaitFor(1, waitVersion);
				Assert.AreEqual(0, first.Count);

				clock.Advance(1);
				first.WaitForCount(1);
				waitVersion = clock.WaitFor(100, waitVersion);
				Assert.AreEqual(1, first.Acknowledged);

				clock.Advance(350);
				first.WaitForCount(2);
				waitVersion = clock.WaitFor(100, waitVersion);
				Assert.AreEqual(
					2,
					first.Count,
					"Missed ticks must coalesce into one export.");

				first.OnExport = () => clock.Elapse(40);
				clock.Advance(100);
				first.WaitForCount(3);
				waitVersion = clock.WaitFor(100, waitVersion);
				first.OnExport = null;

				reporter.SetInterval(TimeSpan.FromMilliseconds(200));
				waitVersion = clock.WaitFor(200, waitVersion);

				DeterministicExporter second = new();
				current = second;
				reporter.SetInterval(TimeSpan.FromMilliseconds(200));
				clock.Advance(200);
				second.WaitForCount(1);
				waitVersion = clock.WaitFor(200, waitVersion);
				Assert.AreEqual(3, first.Count);

				clock.Advance(500);
				second.WaitForCount(2);

				reporter.SetInterval(TimeSpan.FromDays(100));
				clock.WaitFor(int.MaxValue, waitVersion);
				Assert.AreEqual(1, second.MaximumConcurrent);
			}
			finally
			{
				reporter.Stop();
			}
		}


		[TestMethod]
		public void MetricsReporterRetainsSuspensionAcrossModeChanges()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 1000
				""");
			RecoveringExporter exporter = new();
			MetricsPolicy custom = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromMilliseconds(80)
			};
			custom.AddExporter(exporter);

			scope.Client.EnableMetrics(custom);

			Assert.IsTrue(SpinWait.SpinUntil(
				() => exporter.Count >= 3,
				TimeSpan.FromSeconds(5)));

			scope.RewriteYaml(MetricsConfigYaml("none", "80ms"));
			Thread.Sleep(200);
			Assert.AreEqual(3, exporter.Count);

			scope.RewriteYaml(MetricsConfigYaml("custom", "80ms"));
			Thread.Sleep(180);
			Assert.AreEqual(
				3,
				exporter.Count,
				"The nine skipped cycles before the retry should survive a mode change.");
			Assert.IsTrue(exporter.Recovered.Wait(TimeSpan.FromSeconds(5)));
			Assert.AreEqual(4, exporter.Count);
		}

		[TestMethod]
		public void MetricsReporterRejectsLifecycleReentrancyButAllowsPull()
		{
			ReentrantExporter exporter = new(client);
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromMilliseconds(25)
			};
			policy.AddExporter(exporter);

			client.EnableMetrics(policy);

			try
			{
				Assert.IsTrue(exporter.Completed.Wait(TimeSpan.FromSeconds(5)));
				Assert.IsNotNull(exporter.PullSnapshot);
				Assert.IsInstanceOfType<AerospikeException>(
					exporter.LifecycleException);
				Assert.IsTrue(client.Cluster.MetricsEnabled);
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsFinalExporterDoesNotHoldClusterMetricsLock()
		{
			BlockingExporter exporter = new();
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};
			policy.AddExporter(exporter);
			client.EnableMetrics(policy);
			Task disable = Task.Run(client.DisableMetrics);

			if (!exporter.Entered.Wait(TimeSpan.FromSeconds(5)))
			{
				exporter.Release.Set();
				disable.Wait(TimeSpan.FromSeconds(5));
				Assert.Fail("Final exporter was not invoked.");
			}
			bool lockTaken = false;

			try
			{
				Monitor.TryEnter(
					client.Cluster.listenerLock,
					TimeSpan.FromSeconds(1),
					ref lockTaken);
				Assert.IsTrue(
					lockTaken,
					"Exporter callback must not execute while listenerLock is held.");
				Assert.IsTrue(client.GetMetricsSnapshot().MetricsEnabled);
			}
			finally
			{
				if (lockTaken)
				{
					Monitor.Exit(client.Cluster.listenerLock);
				}
				exporter.Release.Set();
			}

			Assert.IsTrue(disable.Wait(TimeSpan.FromSeconds(5)));
			Assert.IsFalse(client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void MetricsSnapshotDefaultInterfaceMemberIsVirtual()
		{
			MethodInfo method = typeof(IAerospikeClient).GetMethod(
				nameof(IAerospikeClient.GetMetricsSnapshot));

			Assert.IsNotNull(method);
			Assert.IsTrue(method.IsVirtual);
			Assert.IsFalse(method.IsAbstract);
		}

		[TestMethod]
		public void MetricsSnapshotDefaultInterfaceDispatchSupportsOldImplementerShape()
		{
			AssemblyBuilder assembly = AssemblyBuilder.DefineDynamicAssembly(
				new AssemblyName("MetricsDefaultInterfaceFixture"),
				AssemblyBuilderAccess.Run);
			TypeBuilder type = assembly.DefineDynamicModule("fixture")
				.DefineType(
					"LegacyAerospikeClient",
					TypeAttributes.Public | TypeAttributes.Sealed);
			type.AddInterfaceImplementation(typeof(IAerospikeClient));
			type.DefineDefaultConstructor(MethodAttributes.Public);

			foreach (MethodInfo method in typeof(IAerospikeClient).GetMethods())
			{
				if (!method.IsAbstract)
				{
					continue;
				}

				Type[] parameters = method.GetParameters()
					.Select(parameter => parameter.ParameterType)
					.ToArray();
				MethodBuilder implementation = type.DefineMethod(
					method.Name,
					MethodAttributes.Public |
						MethodAttributes.Virtual |
						MethodAttributes.Final |
						MethodAttributes.HideBySig |
						MethodAttributes.NewSlot,
					method.ReturnType,
					parameters);
				ILGenerator il = implementation.GetILGenerator();
				EmitDefaultReturn(il, method.ReturnType);
				type.DefineMethodOverride(implementation, method);
			}

			IAerospikeClient legacy =
				(IAerospikeClient)Activator.CreateInstance(type.CreateType());
			AssertThrows<NullReferenceException>(() =>
				legacy.GetMetricsSnapshot());
			InterfaceMapping map =
				legacy.GetType().GetInterfaceMap(typeof(IAerospikeClient));
			int index = Array.FindIndex(
				map.InterfaceMethods,
				method => method.Name ==
					nameof(IAerospikeClient.GetMetricsSnapshot));
			Assert.IsTrue(index >= 0);
			Assert.AreEqual(
				typeof(IAerospikeClient),
				map.TargetMethods[index].DeclaringType);
		}

		private static void AssertPublicShape<T>(
			params (string Name, Type Type)[] expected)
		{
			Type type = typeof(T);
			Assert.IsTrue(type.IsSealed, $"{type.Name} must be immutable and sealed.");
			PropertyInfo[] properties = type.GetProperties(
				BindingFlags.Instance | BindingFlags.Public);
			CollectionAssert.AreEquivalent(
				expected.Select(item => item.Name).ToArray(),
				properties.Select(property => property.Name).ToArray(),
				$"Unexpected public properties on {type.Name}.");

			foreach ((string name, Type expectedType) in expected)
			{
				PropertyInfo property = properties.Single(
					current => current.Name == name);
				Assert.AreEqual(
					expectedType,
					property.PropertyType,
					$"Unexpected type for {type.Name}.{name}.");
				Assert.IsNull(
					property.SetMethod,
					$"{type.Name}.{name} must not have a public setter.");
			}
		}

		/// <summary>
		/// Record one departure of the node name, as the cluster does on a removal.
		/// </summary>
		private static void AddDeparture(
			MetricsStore store,
			string name,
			string address,
			int port,
			int errorRate,
			Action<NodeMetrics> write,
			NodeMetricsSnapshot file = null)
		{
			write(store.GetOrAddNode(name));
			store.RetireNode(new NodeMetricsSnapshot(
				name,
				address,
				port,
				errorRate,
				null,
				null,
				null,
				file?.FileSyncConnections,
				file?.FileAsyncConnections,
				file?.FileNamespaces));
		}

		[TestMethod]
		public void MetricsStoreAcknowledgeDrainsDepartureAndKeepsSeed()
		{
			MetricsPolicy policy = new();
			MetricsStore store = new(policy);
			AddDeparture(
				store,
				"N1",
				"127.0.0.1",
				3000,
				0,
				metrics => metrics.AddOpened());

			MetricsDepartureCapture first = store.CaptureDepartures();
			Assert.AreEqual(1, first.Nodes.Count);
			Assert.AreEqual(1L, MetricsTestState.ReadDeparted(store, first.Nodes[0]).Connections.Opened);

			AcknowledgeAll(store, first);
			Assert.AreEqual(
				0,
				store.CaptureDepartures().Nodes.Count,
				"An exported departure is not exported again.");

			// The final copy stays as the seed of a rejoin (Q3).
			NodeMetrics rejoined = store.GetOrAddNode("N1");
			rejoined.AddOpened();
			Assert.AreEqual(2L, MetricsTestState.ReadNodes(store)["N1"].Connections.Opened);
		}

		[TestMethod]
		public void MetricsStoreCapsDepartedNamesAndSignalsTruncation()
		{
			MetricsPolicy policy = new();
			MetricsStore store = new(policy);

			for (int i = 0; i < 257; i++)
			{
				AddDeparture(
					store,
					"N" + i,
					"127.0.0.1",
					3000,
					0,
					metrics => metrics.AddOpened());
			}

			MetricsDepartureCapture capture = store.CaptureDepartures();
			Assert.AreEqual(256, capture.Nodes.Count);
			Assert.IsTrue(capture.PossiblyTruncated);

			AcknowledgeAll(store, capture);
			MetricsDepartureCapture after = store.CaptureDepartures();
			Assert.IsFalse(after.PossiblyTruncated);

			AddDeparture(
				store,
				"N257",
				"127.0.0.1",
				3000,
				0,
				metrics => metrics.AddOpened());
			MetricsDepartureCapture recovered =
				store.CaptureDepartures();
			Assert.IsTrue(recovered.Nodes.Any(node => node.Name == "N257"));

			// An exported entry stays as a seed until the map needs the space. The newest
			// one is still there.
			store.GetOrAddNode("N255").AddOpened();
			Assert.AreEqual(2L, MetricsTestState.ReadNodes(store)["N255"].Connections.Opened);
		}

		[TestMethod]
		public void MetricsStoreWarnsOnceWhenDepartureTruncationStarts()
		{
			MetricsStore store = new(new MetricsPolicy());
			List<string> warnings = new();
			int testThreadId = Environment.CurrentManagedThreadId;
			Log.SetLevel(Log.Level.WARN);
			Log.SetCallback((level, message) =>
			{
				if (level == Log.Level.WARN && Environment.CurrentManagedThreadId == testThreadId)
				{
					warnings.Add(message);
				}
			});

			try
			{
				for (int i = 0; i < 255; i++)
				{
					Depart(store, "W" + i);
				}
				Assert.AreEqual(0, warnings.Count, "The map is not full yet.");

				// Nothing exports, so every entry stays pending. The drops after the cap
				// are one truncation.
				for (int i = 255; i < 258; i++)
				{
					Depart(store, "W" + i);
				}
				Assert.AreEqual(1, warnings.Count);
				StringAssert.Contains(warnings[0], "256");

				MetricsDepartureCapture capture = store.CaptureDepartures();
				Assert.IsTrue(capture.PossiblyTruncated);
				AcknowledgeAll(store, capture);
				Assert.IsFalse(store.CaptureDepartures().PossiblyTruncated);

				// The map is full of entries that were exported. New names reuse them and
				// stay pending, so the next drop starts a second truncation.
				for (int i = 0; i < 256; i++)
				{
					Depart(store, "X" + i);
				}
				Assert.AreEqual(1, warnings.Count, "A reused slot is not a drop.");

				Depart(store, "X256");
				Assert.AreEqual(2, warnings.Count);
				StringAssert.Contains(warnings[1], "256");
			}
			finally
			{
				Log.SetCallback(null);
				Log.SetLevel(Log.Level.INFO);
			}
		}

		[TestMethod]
		public void MetricsStoreAggregatesRepeatedDepartureNames()
		{
			MetricsPolicy policy = new();
			MetricsStore store = new(policy);

			for (int i = 0; i < 257; i++)
			{
				AddDeparture(
					store,
					"N1",
					"127.0.0.1",
					3000,
					0,
					metrics => metrics.AddOpened());
			}

			MetricsDepartureCapture capture = store.CaptureDepartures();
			Assert.AreEqual(1, capture.Nodes.Count);
			Assert.AreEqual(
				257L,
				MetricsTestState.ReadDeparted(store, capture.Nodes.Single()).Connections.Opened);
			Assert.IsFalse(capture.PossiblyTruncated);

			AcknowledgeAll(store, capture);
			MetricsDepartureCapture after = store.CaptureDepartures();
			Assert.AreEqual(0, after.Nodes.Count);
			Assert.IsFalse(after.PossiblyTruncated);
		}

		[TestMethod]
		public void MetricsStoreRejoinHidesDepartureAndRejectsStaleToken()
		{
			MetricsPolicy policy = new();
			MetricsStore store = new(policy);
			AddDeparture(
				store,
				"N1",
				"127.0.0.1",
				3000,
				0,
				metrics => metrics.AddOpened());
			MetricsDepartureCapture departed =
				store.CaptureDepartures();

			NodeMetrics second = store.GetOrAddNode("N1");
			second.AddOpened();
			AcknowledgeAll(store, departed);

			Assert.AreEqual(
				0,
				store.CaptureDepartures().Nodes.Count,
				"An active node of the same name hides the departed output.");
			Assert.AreEqual(2L, MetricsTestState.ReadNodes(store)["N1"].Connections.Opened);

			store.RetireNode(MetricsTestState.Runtime("N1"));
			AcknowledgeAll(store, departed);

			MetricsDepartureCapture repeated =
				store.CaptureDepartures();
			Assert.AreEqual(1, repeated.Nodes.Count);
			Assert.AreEqual(
				2L,
				MetricsTestState.ReadDeparted(store, repeated.Nodes.Single()).Connections.Opened);
		}

		/// <summary>
		/// Mark a capture as delivered to one exporter and complete it, as one cycle with a
		/// single exporter does.
		/// </summary>
		private static void AcknowledgeAll(MetricsStore store, MetricsDepartureCapture capture)
		{
			object target = new object();
			store.MarkDeparturesDelivered(target, capture);
			store.CompleteDepartures(new[] { target });
		}

		[TestMethod]
		public void MetricsStoreCompleteDeparturesUsesLowestMarkOfTargets()
		{
			MetricsStore store = new(new MetricsPolicy());
			object first = new();
			object second = new();
			Depart(store, "N1");
			MetricsDepartureCapture capture = store.CaptureDepartures();

			store.MarkDeparturesDelivered(first, capture);
			store.CompleteDepartures(new[] { first, second });
			Assert.AreEqual(1, store.CaptureDepartures().Nodes.Count, "One exporter has not had it.");

			store.MarkDeparturesDelivered(second, capture);
			store.CompleteDepartures(Array.Empty<object>());
			Assert.AreEqual(1, store.CaptureDepartures().Nodes.Count, "No target completes nothing.");

			store.CompleteDepartures(new[] { first, second });
			Assert.AreEqual(0, store.CaptureDepartures().Nodes.Count);

			// A capture from before a second departure of the same name does not complete it.
			Depart(store, "N2");
			MetricsDepartureCapture stale = store.CaptureDepartures();
			store.GetOrAddNode("N2");
			store.RetireNode(MetricsTestState.Runtime("N2"));
			store.MarkDeparturesDelivered(first, stale);
			store.CompleteDepartures(new[] { first });
			Assert.AreEqual(
				1,
				store.CaptureDepartures().Nodes.Count(item => item.Name == "N2"),
				"The newer departure of the name stays pending.");
		}

		[TestMethod]
		public void MetricsStoreMarkNeverMovesDown()
		{
			MetricsStore store = new(new MetricsPolicy());
			object target = new();
			Depart(store, "N1");
			MetricsDepartureCapture older = store.CaptureDepartures();
			Depart(store, "N2");
			MetricsDepartureCapture newer = store.CaptureDepartures();
			Assert.IsTrue(newer.MaxRevision > older.MaxRevision);

			store.MarkDeparturesDelivered(target, newer);
			store.MarkDeparturesDelivered(target, older);
			Assert.AreEqual(newer.MaxRevision, store.CaptureDepartures().DeliveredThrough(target));

			// A capture that never limits itself marks through its highest revision.
			Assert.AreEqual(newer.MaxRevision, newer.DeliverableThrough);

			// A hidden entry keeps the mark below its own revision.
			Depart(store, "N3");
			MetricsDepartureCapture hidden = store.CaptureDepartures();
			long hiddenRevision = hidden.Nodes.Single(item => item.Name == "N3").Revision;
			hidden.LimitToVisible(new[] { "N1", "N2" });
			Assert.AreEqual(hiddenRevision - 1, hidden.DeliverableThrough);

			// The limit can only lower the value.
			hidden.LimitToVisible(new[] { "N1", "N2", "N3" });
			Assert.AreEqual(hiddenRevision - 1, hidden.DeliverableThrough);
		}

		[TestMethod]
		public void MetricsDepartureShapeChangePreservesScalarsAndResetsHistograms()
		{
			MetricsPolicy originalPolicy = new()
			{
				LatencyColumns = 3,
				LatencyShift = 1,
				LatencyUnit = MetricsLatencyUnit.Milliseconds
			};
			MetricsStore store = new(originalPolicy);
			AddDeparture(
				store,
				"N1",
				"127.0.0.1",
				3000,
				0,
				metrics =>
				{
					metrics.AddFailure("test", MetricsFailure.Error);
					metrics.AddLatencyNanoseconds(
						"test",
						Latency.LatencyType.READ,
						5_000_000);
				});

			MetricsPolicy replacementPolicy = new(originalPolicy)
			{
				LatencyColumns = 5,
				LatencyShift = 2,
				LatencyUnit = MetricsLatencyUnit.Microseconds
			};
			MetricsDepartureCapture capture =
				store.CaptureDepartures();
			DepartedEntry departed = capture.Nodes.Single();
			NodeMetricsSnapshot node = departed.Final.Snapshot(
				departed.Runtime,
				new MetricsSettings(replacementPolicy).Shape,
				true);
			NamespaceMetricsSnapshot canonical =
				MetricsTestState.FindNamespace(node, "test");

			Assert.AreEqual(1L, canonical.Errors);
			Assert.IsTrue(new[]
			{
				canonical.Latency.Read,
				canonical.Latency.Write,
				canonical.Latency.Batch,
				canonical.Latency.Query,
				node.Latency.Connection
			}.All(latency => latency.Buckets.Count == 5 &&
				latency.Buckets.All(value => value == 0) &&
				latency.Sum == 0 &&
				latency.Count == 0 &&
				latency.Min == 0 &&
				latency.Max == 0));
		}

		[TestMethod]
		public void MetricsDepartureRepeatedNameKeepsFileCountsOfLatestDeparture()
		{
			MetricsStore store = new(new MetricsPolicy());

			AddDeparture(
				store,
				"N1",
				"127.0.0.1",
				3000,
				0,
				metrics => metrics.AddOpened(),
				CreateFileNode(2, 1));
			AddDeparture(
				store,
				"N1",
				"127.0.0.2",
				3000,
				0,
				metrics => metrics.AddOpened(),
				CreateFileNode(3, 2));

			// The always-on node counters restart when a node rejoins (7.6 rule 6), so the
			// file fields are those of the latest node. The store counts continue.
			DepartedEntry departed =
				store.CaptureDepartures().Nodes.Single();
			Assert.AreEqual(3L, departed.Runtime.FileNamespaces["test"].Errors);
			Assert.AreEqual(2, departed.Runtime.FileSyncConnections.opened);
			Assert.AreEqual(
				2L,
				MetricsTestState.ReadDeparted(store, departed).Connections.Opened);
		}

		[TestMethod]
		public void MetricsFileHasOnlyReleasedColumns()
		{
			client.DisableMetrics();
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				UsageEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			});

			try
			{
				Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-file-columns");
				client.Put(null, key, new Bin("b", 1));
				client.Get(null, key);
				client.Delete(null, key);

				MetricsSnapshot snapshot = client.GetMetricsSnapshot();
				string reportDir = Path.Combine(
					Path.GetTempPath(),
					$"as-metrics-columns-{Guid.NewGuid():N}");
				Directory.CreateDirectory(reportDir);

				try
				{
					using (MetricsWriter writer = new(reportDir))
					{
						writer.Export(snapshot);
					}
					string[] lines = File.ReadAllLines(
						Directory.GetFiles(reportDir, "metrics-*.log").Single());

					Assert.AreEqual(2, lines.Length);
					Assert.AreEqual(
						" header(2) cluster[name,clientType,clientVersion,appId,label[],cpu,mem,recoverQueueSize,invalidNodeCount,commandCount,retryCount,delayQueueTimeoutCount,asyncThreadsInUse,asyncCompletionPortsInUse,node[]] label[name,value] node[name,address,port,syncConn,asyncConn,namespace[]] conn[inUse,inPool,opened,closed] namespace[name,errors,timeouts,keyBusy,bytesIn,bytesOut,latency[]] latency(7,1)[type[l1,l2,l3...]]",
						RemoveTimestamp(lines[0]));
					Assert.IsTrue(
						System.Text.RegularExpressions.Regex.IsMatch(
							RemoveTimestamp(lines[1]),
							@"^ cluster\[[^\[\],]*,c#,[^\[\],]+,[^\[\],]*,(\[\[.*\]\])?,\d+,\d+,\d+,\d+,\d+,\d+,\d+,\d+,\d+,\[\["),
						lines[1]);

					foreach (string line in lines)
					{
						foreach (string text in new[]
						{
							"feature", "validation", "recordTooBig", "deviceOverload",
							"usage", "clientTimeout", "serverTimeout"
						})
						{
							Assert.IsFalse(
								line.Contains(text, StringComparison.OrdinalIgnoreCase),
								text + " in: " + line);
						}
					}

					Node node = client.Cluster.Nodes[0];
					List<FileRow> rows = ParseNodeRows(lines[1], node.Name);
					Assert.IsTrue(rows.Any(item => item.Name == SuiteHelpers.ns));
					Assert.IsTrue(rows.All(item =>
						item.Write.Length == 7 &&
						item.Read.Length == 7 &&
						item.Batch.Length == 7 &&
						item.Query.Length == 7 &&
						item.Conn.Length == 7));
				}
				finally
				{
					Directory.Delete(reportDir, true);
				}
			}
			finally
			{
				client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsFileErrorsFollowNodeCountersNotTheSampledStore()
		{
			client.DisableMetrics();
			Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-file-errors");
			client.Put(null, key, new Bin("b", 1));
			WritePolicy wrongGeneration = new()
			{
				generationPolicy = GenerationPolicy.EXPECT_GEN_EQUAL,
				generation = 100_000,
				maxRetries = 0
			};
			Node node = client.Cluster.Nodes[0];

			// One failure while metrics are off. Only the always-on counters see it.
			AssertThrows<AerospikeException>(() =>
				client.Put(wrongGeneration, key, new Bin("b", 2)));
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			});

			try
			{
				client.Put(null, key, new Bin("b", 3));
				AssertThrows<AerospikeException>(() =>
					client.Put(wrongGeneration, key, new Bin("b", 4)));

				MetricsSnapshot snapshot = client.GetMetricsSnapshot();
				NodeMetricsSnapshot nodeSnapshot = snapshot.Nodes.Single(
					item => item.Name == node.Name);
				NamespaceMetricsSnapshot sampled = nodeSnapshot.Namespaces.Single(
					item => item.Name == SuiteHelpers.ns);
				FileRow row = ParseNodeRows(
					ExportFileLines(snapshot)[0],
					node.Name).Single(item => item.Name == SuiteHelpers.ns);

				// The file shows the cumulative node counters, not the sampled series (Q2).
				Assert.AreEqual(node.GetErrorCountByNS(SuiteHelpers.ns), row.Errors);
				Assert.AreEqual(node.GetTimeoutCountbyNS(SuiteHelpers.ns), row.Timeouts);
				Assert.AreEqual(node.GetKeyBusyCountByNS(SuiteHelpers.ns), row.KeyBusy);
				Assert.IsTrue(row.Errors > sampled.Errors);
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
			}
		}

		[TestMethod]
		public void MetricsFileErrorsFollowNodeCountersWithSamplerZero()
		{
			client.DisableMetrics();
			Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-file-sampler-zero");
			client.Put(null, key, new Bin("b", 1));
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(0)
			});

			try
			{
				Node node = client.Cluster.Nodes[0];
				// A sampler of 0 never samples a call. A direct latency sample makes the row.
				node.GetMetrics().AddLatency(SuiteHelpers.ns, Latency.LatencyType.READ, 1);
				WritePolicy wrongGeneration = new()
				{
					generationPolicy = GenerationPolicy.EXPECT_GEN_EQUAL,
					generation = 100_000,
					maxRetries = 0
				};
				AssertThrows<AerospikeException>(() =>
					client.Put(wrongGeneration, key, new Bin("b", 2)));

				MetricsSnapshot snapshot = client.GetMetricsSnapshot();
				NamespaceMetricsSnapshot sampled = snapshot.Nodes
					.Single(item => item.Name == node.Name)
					.Namespaces.Single(item => item.Name == SuiteHelpers.ns);
				FileRow row = ParseNodeRows(ExportFileLines(snapshot)[0], node.Name)
					.Single(item => item.Name == SuiteHelpers.ns);

				Assert.AreEqual(0L, sampled.Errors);
				Assert.IsTrue(node.GetErrorCountByNS(SuiteHelpers.ns) > 0);
				Assert.AreEqual(node.GetErrorCountByNS(SuiteHelpers.ns), row.Errors);
				Assert.AreEqual(node.GetTimeoutCountbyNS(SuiteHelpers.ns), row.Timeouts);
				Assert.AreEqual(node.GetKeyBusyCountByNS(SuiteHelpers.ns), row.KeyBusy);
				Assert.AreEqual(snapshot.LatencyColumns, row.Read.Length);
				Assert.AreEqual(snapshot.LatencyColumns, row.Write.Length);
				Assert.AreEqual(1L, row.Read.Sum());
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
			}
		}

		[TestMethod]
		public void ApplicationOwnedMetricsWriterPayloadFollowsReleasedFormat()
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-custom-payload-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);
			MetricsWriter writer = new(reportDir);

			try
			{
				FilePayloadExporter capture = new();
				MetricsPolicy policy = new()
				{
					Exporter = MetricsExporterMode.Custom,
					ExportInterval = TimeSpan.FromHours(1)
				};
				policy.AddExporter(writer);
				policy.AddExporter(capture);
				client.EnableMetrics(policy);
				Node node = client.Cluster.Nodes[0];
				const string ns = "custom-payload";
				node.GetMetrics().AddLatency(ns, Latency.LatencyType.READ, 1);
				node.AddBytesIn(ns, 5);
				node.AddBytesOut(ns, 6);
				node.AddError(ns);

				client.DisableMetrics();

				string path = Directory.GetFiles(reportDir, "metrics-*.log").Single();
				string[] lines = File.ReadAllLines(path);
				Assert.AreEqual(2, lines.Length);
				StringAssert.StartsWith(
					RemoveTimestamp(lines[0]),
					" header(2) cluster[name,clientType,clientVersion,appId,label[],cpu,mem,recoverQueueSize,invalidNodeCount,commandCount,retryCount,delayQueueTimeoutCount,asyncThreadsInUse,asyncCompletionPortsInUse,node[]] label[name,value] node[name,address,port,syncConn,asyncConn,namespace[]] conn[inUse,inPool,opened,closed] namespace[name,errors,timeouts,keyBusy,bytesIn,bytesOut,latency[]] latency(");
				MetricsSnapshot snapshot = capture.Snapshot;
				Assert.IsNotNull(snapshot);
				StringAssert.StartsWith(
					RemoveTimestamp(lines[1]),
					$" cluster[{snapshot.ClusterName},c#,{snapshot.ClientVersion},{snapshot.File.AppId},,");
				FileRow row = ParseNodeRows(lines[1], node.Name)
					.Single(item => item.Name == ns);
				Assert.AreEqual(node.GetErrorCountByNS(ns), row.Errors);
				Assert.AreEqual(5L, row.BytesIn);
				Assert.AreEqual(6L, row.BytesOut);
				Assert.AreEqual(1L, row.Read.Sum());

				// Dispose closes the file: it can be opened exclusively.
				writer.Dispose();
				using FileStream exclusive = new(
					path,
					FileMode.Open,
					FileAccess.ReadWrite,
					FileShare.None);
			}
			finally
			{
				writer.Dispose();
				if (client.Cluster.MetricsEnabled)
				{
					client.DisableMetrics();
				}
				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		[TestMethod]
		public void MetricsFileHasNoRowForNamespaceWithOnlyFailedCalls()
		{
			client.DisableMetrics();
			Key key = new(SuiteHelpers.ns, SuiteHelpers.set, "metrics-file-failed-only");
			client.Put(null, key, new Bin("b", 1));
			Node node = client.Cluster.Nodes[0];
			client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			});

			try
			{
				long errors = node.GetErrorCountByNS(SuiteHelpers.ns);
				AssertThrows<AerospikeException>(() => client.Put(
					new WritePolicy
					{
						generationPolicy = GenerationPolicy.EXPECT_GEN_EQUAL,
						generation = 100_000,
						maxRetries = 0
					},
					key,
					new Bin("b", 2)));

				MetricsSnapshot snapshot = client.GetMetricsSnapshot();
				List<FileRow> rows = ParseNodeRows(
					ExportFileLines(snapshot)[0],
					node.Name);

				// A row needs a latency count (as released); the counters still rise.
				Assert.IsFalse(rows.Any(item => item.Name == SuiteHelpers.ns));
				Assert.IsTrue(node.GetErrorCountByNS(SuiteHelpers.ns) > errors);
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
			}
		}

		[TestMethod]
		public void MetricsWriterPreservesHeader2GoldenFormat()
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-golden-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);

			try
			{
				Dictionary<string, string> labels = new()
				{
					["region"] = "west",
					["zone"] = "1"
				};
				NamespaceMetricsSnapshot ns = new(
					"test",
					0,
					0,
					0,
					0,
					0,
					0,
					12,
					13,
					new NamespaceLatencyMetricsSnapshot(
						read: new LatencyHistogramSnapshot([7L, 8L, 9L]),
						write: new LatencyHistogramSnapshot([4L, 5L, 6L]),
						batch: new LatencyHistogramSnapshot([10L, 11L, 12L]),
						query: new LatencyHistogramSnapshot([13L, 14L, 15L])),
					9,
					10,
					11);
				NodeMetricsSnapshot activeNode = new(
					"N1",
					"127.0.0.1",
					3000,
					0,
					ConnectionMetricsSnapshot.Empty,
					new NodeLatencyMetricsSnapshot(new LatencyHistogramSnapshot([1L, 2L, 3L])),
					[ns],
					new ConnectionStats(1, 2, 3, 4),
					new ConnectionStats(5, 6, 7, 8));
				NodeMetricsSnapshot departedNode = new(
					"N2",
					"127.0.0.2",
					3001,
					0,
					ConnectionMetricsSnapshot.Empty,
					NodeLatencyMetricsSnapshot.Empty,
					Array.Empty<NamespaceMetricsSnapshot>(),
					new ConnectionStats(16, 17, 18, 19),
					new ConnectionStats(20, 21, 22, 23));
				MetricsSnapshot snapshot = new(
					DateTimeOffset.UtcNow,
					true,
					true,
					true,
					"csharp",
					"9.9.9",
					"cluster",
					"app",
					labels,
					MetricsLatencyUnit.Milliseconds,
					3,
					1,
					new ClusterMetricsSnapshot(0, 0, 0, 5),
					null,
					[activeNode],
					[departedNode],
					false,
					new MetricsFileFields("app", 12.75, 34, 6, 7, 8, 9, 10, 11),
					[activeNode]);

				using MetricsWriter writer = new(reportDir);
				writer.Export(snapshot);

				string[] lines = File.ReadAllLines(
					Directory.GetFiles(reportDir, "metrics-*.log").Single());
				Assert.AreEqual(3, lines.Length);
				Assert.AreEqual(
					" header(2) cluster[name,clientType,clientVersion,appId,label[],cpu,mem,recoverQueueSize,invalidNodeCount,commandCount,retryCount,delayQueueTimeoutCount,asyncThreadsInUse,asyncCompletionPortsInUse,node[]] label[name,value] node[name,address,port,syncConn,asyncConn,namespace[]] conn[inUse,inPool,opened,closed] namespace[name,errors,timeouts,keyBusy,bytesIn,bytesOut,latency[]] latency(3,1)[type[l1,l2,l3...]]",
					RemoveTimestamp(lines[0]));
				Assert.AreEqual(
					" cluster[cluster,c#,9.9.9,app,[[region,west],[zone,1]],12,34,5,6,7,8,9,10,11,[[N1,127.0.0.1,3000,2,1,3,4,6,5,7,8,[,0,0,0,0,0,[conn[1,2,3],write[0,0,0],read[0,0,0],batch[0,0,0],query[0,0,0]]],[test,9,10,11,12,13,[conn[0,0,0],write[4,5,6],read[7,8,9],batch[10,11,12],query[13,14,15]]]]]]]]",
					RemoveTimestamp(lines[1]));
				Assert.AreEqual(
					" node[N2,127.0.0.2,3001,17,16,18,19,21,20,22,23,[]]]]",
					RemoveTimestamp(lines[2]));
			}
			finally
			{
				if (Directory.Exists(reportDir))
				{
					Directory.Delete(reportDir, true);
				}
			}
		}

		// Tests of the learn-metrics file for the edge-case list of Q2 (plan 14.2).

		private static string NewReportDir(string tag)
		{
			return Path.Combine(Path.GetTempPath(), $"as-metrics-{tag}-{Guid.NewGuid():N}");
		}

		private static void DeleteReportDir(string reportDir)
		{
			if (Directory.Exists(reportDir))
			{
				Directory.Delete(reportDir, true);
			}
		}

		/// <summary>
		/// Read a metrics file that a writer can still have open.
		/// </summary>
		private static string[] ReadSharedLines(string path)
		{
			using FileStream stream = new(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
			using StreamReader reader = new(stream);
			return reader.ReadToEnd().Split('\n', StringSplitOptions.RemoveEmptyEntries);
		}

		private static string[] SingleFileLines(string reportDir)
		{
			return ReadSharedLines(Directory.GetFiles(reportDir, "metrics-*.log").Single());
		}

		private static int CountLines(string[] lines, string kind)
		{
			return lines.Count(line => RemoveTimestamp(line).StartsWith(kind));
		}

		private static NodeMetricsSnapshot FileNode(
			string name,
			params NamespaceMetricsSnapshot[] rows)
		{
			return new NodeMetricsSnapshot(
				name,
				"127.0.0.1",
				3000,
				0,
				ConnectionMetricsSnapshot.Empty,
				NodeLatencyMetricsSnapshot.Empty,
				rows,
				new ConnectionStats(1, 2, 3, 4),
				new ConnectionStats(5, 6, 7, 8));
		}

		private static NamespaceMetricsSnapshot FileRowWithRead(string name)
		{
			return new NamespaceMetricsSnapshot(
				name,
				0,
				0,
				0,
				0,
				0,
				0,
				12,
				13,
				new NamespaceLatencyMetricsSnapshot(
					read: new LatencyHistogramSnapshot([7L, 8L, 9L]),
					write: new LatencyHistogramSnapshot([4L, 5L, 6L]),
					batch: new LatencyHistogramSnapshot([10L, 11L, 12L]),
					query: new LatencyHistogramSnapshot([13L, 14L, 15L])),
				9,
				10,
				11);
		}

		private static MetricsSnapshot FileSnapshot(
			NodeMetricsSnapshot[] active,
			NodeMetricsSnapshot[] departed)
		{
			return new MetricsSnapshot(
				DateTimeOffset.UtcNow,
				true,
				true,
				true,
				"csharp",
				"9.9.9",
				"cluster",
				"app",
				new Dictionary<string, string>(),
				MetricsLatencyUnit.Milliseconds,
				3,
				1,
				new ClusterMetricsSnapshot(0, 0, 0, 5),
				null,
				active,
				departed,
				false,
				new MetricsFileFields("app", 12.75, 34, 6, 7, 8, 9, 10, 11),
				active);
		}

		private static MetricsPolicy FileExportPolicy(string reportDir)
		{
			return new MetricsPolicy
			{
				Exporter = MetricsExporterMode.File,
				ReportDir = reportDir,
				ExportInterval = TimeSpan.FromHours(1),
				OperationalEnabled = true,
				Sampler = MetricsSampler.FromProbability(1)
			};
		}

		private static Key FileTestKey(string id)
		{
			return new Key(SuiteHelpers.ns, SuiteHelpers.set, "metrics-file-" + id);
		}

		private static void SetNodeActive(Node node, bool value)
		{
			FieldInfo active = typeof(Node).GetField(
				"active",
				BindingFlags.Instance | BindingFlags.NonPublic);
			Assert.IsNotNull(active);
			active.SetValue(node, value);
		}

		[TestMethod]
		public void MetricsFileNodeWithoutRowsWritesEmptyRowList()
		{
			// E11: a node with no file rows has an empty row list, as at stage.
			string[] lines = ExportFileLines(FileSnapshot(
				[FileNode("N1")],
				[FileNode("N2")]));

			Assert.AreEqual(2, lines.Length);
			StringAssert.EndsWith(RemoveTimestamp(lines[0]), "[N1,127.0.0.1,3000,2,1,3,4,6,5,7,8,[]]]]]");
			Assert.AreEqual(
				" node[N2,127.0.0.1,3000,2,1,3,4,6,5,7,8,[]]]]",
				RemoveTimestamp(lines[1]));
		}

		[TestMethod]
		public void MetricsFileTierZeroYamlWritesHeaderAndClusterLineWithoutNamespaceRows()
		{
			foreach (string metricsSwitch in new[] { "enabled: true", "enable: true" })
			{
				string reportDir = NewReportDir("tier0");
				string yaml = string.Join(
					'\n',
					"version: 1.2.0",
					"dynamic:",
					"  client:",
					"    tend_interval: 5000",
					"  metrics:",
					"    " + metricsSwitch,
					"    exporter: file",
					$"    report_dir: \"{reportDir}\"",
					"    export_interval: 1h",
					"    extended:",
					"      operational:",
					"        enabled: false");

				try
				{
					using ConfigClientScope scope = ConfigClientScope.Create(yaml);
					Assert.IsTrue(scope.Client.Cluster.MetricsEnabled, metricsSwitch);
					Key key = FileTestKey("tier0");
					scope.Client.Put(null, key, new Bin("b", "v"));
					scope.Client.Delete(null, key);

					// Switching metrics off in the file makes the final write.
					scope.RewriteYaml(DisabledYaml);

					string[] lines = SingleFileLines(reportDir);
					Assert.AreEqual(2, lines.Length, metricsSwitch);
					StringAssert.StartsWith(RemoveTimestamp(lines[0]), " header(2) ");
					System.Text.RegularExpressions.Match cluster =
						System.Text.RegularExpressions.Regex.Match(
							RemoveTimestamp(lines[1]),
							@"^ cluster\[[^,]*,c#,[^,]*,[^,]*,[^,]*,\d+,\d+,\d+,(?<invalid>\d+),(?<command>\d+),(?<retry>\d+),(?<delay>\d+),\d+,\d+,\[");
					Assert.IsTrue(cluster.Success, lines[1]);
					Assert.AreEqual(
						scope.Client.Cluster.InvalidNodeCount,
						int.Parse(cluster.Groups["invalid"].Value),
						metricsSwitch);

					// E6: commandCount stays 0 when operational is off.
					Assert.AreEqual("0", cluster.Groups["command"].Value, metricsSwitch);
					Assert.AreEqual(
						0,
						RowPattern.Matches(lines[1]).Count,
						"No namespace rows without operational: " + metricsSwitch);
				}
				finally
				{
					DeleteReportDir(reportDir);
				}
			}
		}

		[TestMethod]
		public void MetricsFileApplicationWriterDisposeClosesFileAndRejectsExport()
		{
			string reportDir = NewReportDir("dispose");

			try
			{
				MetricsWriter writer = new(reportDir);
				MetricsSnapshot snapshot = FileSnapshot([FileNode("N1")], []);
				writer.Export(snapshot);
				writer.Dispose();
				writer.Dispose();

				Assert.Throws<ObjectDisposedException>(() => writer.Export(snapshot));
				string path = Directory.GetFiles(reportDir, "metrics-*.log").Single();
				Assert.AreEqual(2, File.ReadAllLines(path).Length);

				// The file is closed: an exclusive open succeeds.
				using FileStream exclusive = new(path, FileMode.Open, FileAccess.Read, FileShare.None);
				Assert.IsTrue(exclusive.Length > 0);
			}
			finally
			{
				DeleteReportDir(reportDir);
			}
		}

		[TestMethod]
		public void MetricsFileSameWriterAsListenerAndExporterIsRejected()
		{
			// The plan expected one write per channel. The released validation already rejects
			// this setup, so the case can not occur (finding of 14.2 item 4).
			string reportDir = NewReportDir("same-writer");
			using ConfigClientScope scope = CreateDepartureScope();

			try
			{
				using MetricsWriter writer = new(reportDir);
				MetricsPolicy policy = new()
				{
					Listener = writer,
					Exporter = MetricsExporterMode.Custom,
					ExportInterval = TimeSpan.FromHours(1)
				};
				policy.AddExporter(writer);

				AerospikeException e = Assert.Throws<AerospikeException>(
					() => scope.Client.EnableMetrics(policy));

				Assert.AreEqual(ResultCode.PARAMETER_ERROR, e.Result);
				Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
			}
			finally
			{
				DeleteReportDir(reportDir);
			}
		}

		[TestMethod]
		public void MetricsFileListenerAndExporterWritersEachWriteTheirChannel()
		{
			string listenerDir = NewReportDir("listener");
			string exporterDir = NewReportDir("exporter");
			using ConfigClientScope scope = CreateDepartureScope();

			try
			{
				using MetricsWriter listenerWriter = new(listenerDir);
				using MetricsWriter exporterWriter = new(exporterDir);
				MetricsPolicy policy = new()
				{
					Listener = listenerWriter,
					Exporter = MetricsExporterMode.Custom,
					ExportInterval = TimeSpan.FromHours(1)
				};
				policy.AddExporter(exporterWriter);
				scope.Client.EnableMetrics(policy);
				Cluster cluster = scope.Client.Cluster;
				Node node = cluster.Nodes[0];
				string name = node.Name;

				RemoveNode(cluster, node);
				new CycleDriver(GetMetricsManager(cluster)).Run(2);
				scope.Client.DisableMetrics();

				// Listener channel: one node line from OnNodeClose and the final cluster line.
				string[] listenerLines = SingleFileLines(listenerDir);
				Assert.AreEqual(1, CountLines(listenerLines, " node[" + name + ","));
				Assert.AreEqual(1, CountLines(listenerLines, " cluster["));

				// Exporter channel: one departed line, and a cluster line for each export.
				string[] exporterLines = SingleFileLines(exporterDir);
				Assert.AreEqual(1, CountLines(exporterLines, " node[" + name + ","));
				Assert.AreEqual(3, CountLines(exporterLines, " cluster["));
			}
			finally
			{
				DeleteReportDir(listenerDir);
				DeleteReportDir(exporterDir);
			}
		}

		[TestMethod]
		public void MetricsFileListenerOnlyNodeCloseWritesOneNodeLine()
		{
			string reportDir = NewReportDir("listener-only");
			using ConfigClientScope scope = CreateDepartureScope();

			try
			{
				using MetricsWriter writer = new(reportDir);
				scope.Client.EnableMetrics(new MetricsPolicy
				{
					Listener = writer,
					Exporter = MetricsExporterMode.None,
					ExportInterval = TimeSpan.FromHours(1)
				});
				Cluster cluster = scope.Client.Cluster;
				Node node = cluster.Nodes[0];
				string name = node.Name;

				RemoveNode(cluster, node);

				// The tend thread calls OnSnapshot for each metrics interval.
				writer.OnSnapshot(cluster);
				writer.OnSnapshot(cluster);

				string[] lines = SingleFileLines(reportDir);
				Assert.AreEqual(1, CountLines(lines, " node[" + name + ","));
				Assert.AreEqual(2, CountLines(lines, " cluster["));
				Assert.AreEqual(
					1,
					scope.Client.GetMetricsSnapshot().NodesDeparted.Count(item => item.Name == name),
					"The departed entry stays for exporters; the listener writes no departed line.");

				scope.Client.DisableMetrics();
				lines = SingleFileLines(reportDir);
				Assert.AreEqual(1, CountLines(lines, " node[" + name + ","));
				Assert.AreEqual(3, CountLines(lines, " cluster["));
			}
			finally
			{
				DeleteReportDir(reportDir);
			}
		}

		[TestMethod]
		public void MetricsFileFinalWriteAtDisableIsOneClusterLineAndLateCallLeavesFileUnchanged()
		{
			string reportDir = NewReportDir("final-disable");
			Key key = FileTestKey("final-disable");

			try
			{
				client.EnableMetrics(FileExportPolicy(reportDir));
				client.Put(null, key, new Bin("b", "v"));
				client.DisableMetrics();

				string[] afterDisable = SingleFileLines(reportDir);
				Assert.AreEqual(2, afterDisable.Length);
				Assert.AreEqual(1, CountLines(afterDisable, " header(2) "));
				Assert.AreEqual(1, CountLines(afterDisable, " cluster["));

				// A call that completes after the disable does not write to the file.
				client.Put(null, key, new Bin("b", "w"));
				CollectionAssert.AreEqual(afterDisable, SingleFileLines(reportDir));
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
				DeleteReportDir(reportDir);
			}
		}

		[TestMethod]
		public void MetricsFileFinalWriteAtCloseWritesDepartedLine()
		{
			string reportDir = NewReportDir("final-close");
			using ConfigClientScope scope = CreateDepartureScope();

			try
			{
				scope.Client.EnableMetrics(FileExportPolicy(reportDir));
				Cluster cluster = scope.Client.Cluster;
				Node node = cluster.Nodes[0];
				string name = node.Name;
				RemoveNode(cluster, node);

				scope.Client.Close();

				string[] lines = SingleFileLines(reportDir);
				Assert.AreEqual(3, lines.Length);
				Assert.AreEqual(1, CountLines(lines, " header(2) "));
				Assert.AreEqual(1, CountLines(lines, " cluster["));
				Assert.AreEqual(1, CountLines(lines, " node[" + name + ","));
			}
			finally
			{
				DeleteReportDir(reportDir);
			}
		}

		[TestMethod]
		public void MetricsFileReenableOpensNewFileWithOwnHeader()
		{
			// Rule: a header is written only when a new file opens. A disable closes the file,
			// and the next enable opens a new file.
			string reportDir = NewReportDir("reenable");
			Key key = FileTestKey("reenable");

			try
			{
				for (int round = 0; round < 2; round++)
				{
					client.EnableMetrics(FileExportPolicy(reportDir));
					client.Put(null, key, new Bin("b", "v"));
					client.DisableMetrics();
				}

				string[] files = Directory.GetFiles(reportDir, "metrics-*.log");
				Assert.AreEqual(2, files.Length);

				foreach (string file in files)
				{
					string[] lines = ReadSharedLines(file);
					Assert.AreEqual(2, lines.Length);
					Assert.AreEqual(1, CountLines(lines, " header(2) "));
					Assert.AreEqual(1, CountLines(lines, " cluster["));
				}
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
				DeleteReportDir(reportDir);
			}
		}

		[TestMethod]
		public void MetricsFileReshapeWhileOpenWritesNewHeaderBeforeNewWidthLines()
		{
			string reportDir = NewReportDir("reshape");
			Key key = FileTestKey("reshape");

			try
			{
				using MetricsWriter writer = new(reportDir);
				MetricsPolicy first = FileExportPolicy(reportDir);
				first.Exporter = MetricsExporterMode.None;
				first.LatencyColumns = 3;
				client.EnableMetrics(first);
				client.Put(null, key, new Bin("b", "v"));
				MetricsSnapshot before = client.GetMetricsSnapshot();
				writer.Export(before);

				MetricsPolicy second = FileExportPolicy(reportDir);
				second.Exporter = MetricsExporterMode.None;
				second.LatencyColumns = 5;
				client.EnableMetrics(second);
				client.Put(null, key, new Bin("b", "w"));
				MetricsSnapshot after = client.GetMetricsSnapshot();
				writer.Export(after);

				string[] files = Directory.GetFiles(reportDir, "metrics-*.log");
				Assert.AreEqual(2, files.Length);
				HashSet<int> widths = new();

				foreach (string file in files)
				{
					string[] lines = ReadSharedLines(file);
					int columns = int.Parse(
						System.Text.RegularExpressions.Regex.Match(lines[0], @"latency\((\d+),").Groups[1].Value);
					widths.Add(columns);

					foreach (string line in lines.Skip(1))
					{
						System.Text.RegularExpressions.MatchCollection buckets =
							System.Text.RegularExpressions.Regex.Matches(
								line,
								@"(?:conn|write|read|batch|query)\[([\d,]*)\]");
						Assert.IsTrue(buckets.Count > 0);

						foreach (System.Text.RegularExpressions.Match bucket in buckets)
						{
							Assert.AreEqual(columns, bucket.Groups[1].Value.Split(',').Length, line);
						}
					}
				}
				CollectionAssert.AreEquivalent(new[] { 3, 5 }, widths.ToArray());

				// The reshape resets histograms only. The byte counters continue.
				long bytesBefore = SumBytesIn(before);
				Assert.IsTrue(bytesBefore > 0);
				Assert.IsTrue(SumBytesIn(after) >= bytesBefore);
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
				DeleteReportDir(reportDir);
			}
		}

		private static long SumBytesIn(MetricsSnapshot snapshot)
		{
			return snapshot.FileNodes
				.SelectMany(node => node.Namespaces)
				.Where(row => row.Name == SuiteHelpers.ns)
				.Sum(row => row.BytesIn);
		}

		[TestMethod]
		public void MetricsFileRotatesAtReportSizeLimit()
		{
			string reportDir = NewReportDir("rotate");
			const long limit = 1_000_000;

			try
			{
				Directory.CreateDirectory(reportDir);
				NamespaceMetricsSnapshot[] rows = Enumerable.Range(0, 30)
					.Select(index => FileRowWithRead("ns" + index))
					.ToArray();
				MetricsSnapshot snapshot = FileSnapshot([FileNode("N1", rows)], []);
				using (MetricsWriter writer = new(reportDir, limit))
				{
					for (int i = 0;
						i < 5_000 && Directory.GetFiles(reportDir, "metrics-*.log").Length < 2;
						i++)
					{
						writer.Export(snapshot);
					}
				}

				string[] files = Directory.GetFiles(reportDir, "metrics-*.log");
				Assert.AreEqual(2, files.Length);

				foreach (string file in files)
				{
					StringAssert.StartsWith(
						RemoveTimestamp(ReadSharedLines(file)[0]),
						" header(2) ");
				}

				// The full file is at or above the limit. The new file has only the header.
				Assert.AreEqual(1, files.Count(file => new FileInfo(file).Length >= limit));
				Assert.AreEqual(1, files.Count(file => new FileInfo(file).Length < limit));
			}
			finally
			{
				DeleteReportDir(reportDir);
			}
		}

		[TestMethod]
		public void MetricsFileMicrosecondUnitWritesBucketsInThatUnitUnderTheSameHeader()
		{
			// Rule: the file has no unit field. The header is the same for every unit, and the
			// buckets use the unit of the policy.
			string reportDir = NewReportDir("microseconds");
			Key key = FileTestKey("microseconds");

			try
			{
				MetricsPolicy policy = FileExportPolicy(reportDir);
				policy.Exporter = MetricsExporterMode.None;
				policy.LatencyUnit = MetricsLatencyUnit.Microseconds;
				client.EnableMetrics(policy);
				client.Put(null, key, new Bin("b", "v"));
				MetricsSnapshot snapshot = client.GetMetricsSnapshot();

				using (MetricsWriter writer = new(reportDir))
				{
					writer.Export(snapshot);
				}
				string[] lines = SingleFileLines(reportDir);
				Assert.AreEqual(2, lines.Length);
				StringAssert.EndsWith(
					RemoveTimestamp(lines[0]),
					"latency(7,1)[type[l1,l2,l3...]]");
				Assert.IsFalse(lines[0].Contains("micro", StringComparison.OrdinalIgnoreCase));

				// A round trip to the server takes more than 32 microseconds: the last bucket.
				List<FileRow> written = snapshot.FileNodes
					.SelectMany(node => ParseNodeRows(lines[1], node.Name))
					.Where(row => row.Name == SuiteHelpers.ns)
					.ToList();
				Assert.AreEqual(1, written.Count);
				Assert.AreEqual(7, written[0].Write.Length);
				Assert.AreEqual(1L, written[0].Write[6]);
			}
			finally
			{
				client.DisableMetrics();
				client.Delete(null, key);
				DeleteReportDir(reportDir);
			}
		}

		[TestMethod]
		public void MetricsFileListsInactiveNodeThatIsStillInNodeArray()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				ExportInterval = TimeSpan.FromHours(1)
			});
			Node node = scope.Client.Cluster.Nodes[0];

			try
			{
				SetNodeActive(node, false);
				MetricsSnapshot snapshot = scope.Client.GetMetricsSnapshot();

				Assert.IsFalse(snapshot.Nodes.Any(item => item.Name == node.Name));
				Assert.IsTrue(snapshot.FileNodes.Any(item => item.Name == node.Name));
				StringAssert.Contains(
					ExportFileLines(snapshot)[0],
					"[" + node.Name + ",");
			}
			finally
			{
				SetNodeActive(node, true);
				scope.Client.DisableMetrics();
			}
		}

		private sealed record FileRow(
			string Name,
			long Errors,
			long Timeouts,
			long KeyBusy,
			long BytesIn,
			long BytesOut,
			long[] Conn,
			long[] Write,
			long[] Read,
			long[] Batch,
			long[] Query);

		private static readonly System.Text.RegularExpressions.Regex RowPattern = new(
			@"(?<=[\[,])(?<name>[^,\[\]]*),(?<e>\d+),(?<t>\d+),(?<k>\d+),(?<bi>\d+),(?<bo>\d+),\[conn\[(?<conn>[\d,]*)\],write\[(?<write>[\d,]*)\],read\[(?<read>[\d,]*)\],batch\[(?<batch>[\d,]*)\],query\[(?<query>[\d,]*)\]\]\]");

		private static long[] ParseBuckets(string text)
		{
			return text.Length == 0
				? Array.Empty<long>()
				: text.Split(',').Select(long.Parse).ToArray();
		}

		private static readonly System.Text.RegularExpressions.Regex NodeHeaderPattern = new(
			@"\[(?<name>[^,\[\]]+),[^,\[\]]*,\d+,(?:\d+,){7}\d+,\[");

		/// <summary>
		/// Return the namespace rows of one node of a cluster line, or of a departed node line.
		/// </summary>
		private static List<FileRow> ParseNodeRows(string line, string nodeName)
		{
			System.Text.RegularExpressions.MatchCollection headers =
				NodeHeaderPattern.Matches(line);
			List<FileRow> rows = new();

			for (int i = 0; i < headers.Count; i++)
			{
				if (headers[i].Groups["name"].Value != nodeName)
				{
					continue;
				}
				int start = headers[i].Index + headers[i].Length - 1;
				int end = i + 1 < headers.Count ? headers[i + 1].Index : line.Length;

				foreach (System.Text.RegularExpressions.Match match in
					RowPattern.Matches(line[start..end]))
				{
					rows.Add(new FileRow(
						match.Groups["name"].Value,
						long.Parse(match.Groups["e"].Value),
						long.Parse(match.Groups["t"].Value),
						long.Parse(match.Groups["k"].Value),
						long.Parse(match.Groups["bi"].Value),
						long.Parse(match.Groups["bo"].Value),
						ParseBuckets(match.Groups["conn"].Value),
						ParseBuckets(match.Groups["write"].Value),
						ParseBuckets(match.Groups["read"].Value),
						ParseBuckets(match.Groups["batch"].Value),
						ParseBuckets(match.Groups["query"].Value)));
				}
				return rows;
			}
			Assert.Fail("Node " + nodeName + " is not in the line.");
			return rows;
		}

		/// <summary>
		/// Write the snapshot with a new writer and return the lines after the header.
		/// </summary>
		private static string[] ExportFileLines(MetricsSnapshot snapshot)
		{
			string reportDir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-lines-{Guid.NewGuid():N}");
			Directory.CreateDirectory(reportDir);

			try
			{
				using (MetricsWriter writer = new(reportDir))
				{
					writer.Export(snapshot);
				}
				return File.ReadAllLines(
					Directory.GetFiles(reportDir, "metrics-*.log").Single())
					.Skip(1)
					.ToArray();
			}
			finally
			{
				Directory.Delete(reportDir, true);
			}
		}

		private static string RemoveTimestamp(string line)
		{
			Assert.IsTrue(line.Length >= 19);
			return line[19..];
		}

		private static string MetricsConfigYaml(string exporter, string interval)
		{
			return $"""
				version: 1.2.0
				dynamic:
				  metrics:
				    enabled: true
				    exporter: {exporter}
				    export_interval: {interval}
				""";
		}

		private static string MetricsIdentityYaml(
			string appId,
			string region,
			bool enabled)
		{
			return $"""
				version: 1.2.0
				dynamic:
				  client:
				    app_id: {appId}
				    tend_interval: 1000
				  metrics:
				    enabled: {enabled.ToString().ToLowerInvariant()}
				    exporter: none
				    labels:
				      region: {region}
				""";
		}

		private static void EmitDefaultReturn(ILGenerator il, Type returnType)
		{
			if (returnType == typeof(void))
			{
				il.Emit(OpCodes.Ret);
				return;
			}

			if (!returnType.IsValueType)
			{
				il.Emit(OpCodes.Ldnull);
				il.Emit(OpCodes.Ret);
				return;
			}

			LocalBuilder value = il.DeclareLocal(returnType);
			il.Emit(OpCodes.Ldloca_S, value);
			il.Emit(OpCodes.Initobj, returnType);
			il.Emit(OpCodes.Ldloc, value);
			il.Emit(OpCodes.Ret);
		}

		private static NodeMetricsSnapshot CreateFileNode(long errors, int opened)
		{
			return new NodeMetricsSnapshot(
				"N1",
				string.Empty,
				0,
				0,
				null,
				null,
				null,
				new ConnectionStats(0, 0, opened, 0),
				new ConnectionStats(0, 0, 0, 0),
				new Dictionary<string, MetricsNamespaceFile>
				{
					["test"] = new MetricsNamespaceFile(errors, 0, 0)
				});
		}

		private static void AssertThrows<T>(Action action) where T : Exception
		{
			try
			{
				action();
				Assert.Fail("Expected " + typeof(T).Name);
			}
			catch (T)
			{
			}
		}

		private sealed class ManualMetricsClock : IMetricsClock
		{
			private readonly object sync = new();
			private readonly AutoResetEvent advanced = new(false);
			private readonly ManualResetEventSlim waitChanged = new(false);
			private long milliseconds;
			private int waitVersion;
			private int lastWait;

			public long GetTimestamp()
			{
				lock (sync)
				{
					return milliseconds;
				}
			}

			public long GetElapsedNanoseconds(long startTimestamp)
			{
				lock (sync)
				{
					return (milliseconds - startTimestamp) * 1_000_000;
				}
			}

			public void Wait(AutoResetEvent wake, int waitMilliseconds)
			{
				lock (sync)
				{
					lastWait = waitMilliseconds;
					waitVersion++;
				}
				waitChanged.Set();
				WaitHandle.WaitAny(new WaitHandle[] { wake, advanced });
			}

			internal void Advance(int elapsed)
			{
				Elapse(elapsed);
				advanced.Set();
			}

			internal void Elapse(int elapsed)
			{
				lock (sync)
				{
					milliseconds += elapsed;
				}
			}

			internal int WaitFor(int expected, int afterVersion)
			{
				DateTime deadline =
					DateTime.UtcNow + TimeSpan.FromSeconds(5);

				while (true)
				{
					lock (sync)
					{
						if (waitVersion > afterVersion &&
							lastWait == expected)
						{
							return waitVersion;
						}
					}

					TimeSpan remaining = deadline - DateTime.UtcNow;
					if (remaining <= TimeSpan.Zero ||
						!waitChanged.Wait(remaining))
					{
						Assert.Fail(
							$"Expected clock wait {expected} after version {afterVersion}.");
					}
					waitChanged.Reset();
				}
			}
		}

		private sealed class DeterministicExporter : IMetricsExporter
		{
			private readonly ManualResetEventSlim exported = new(false);
			private int count;
			private int concurrent;
			private int maximumConcurrent;

			internal int Count => Volatile.Read(ref count);
			internal int Acknowledged;
			internal int FailuresRemaining;
			internal Action OnExport;
			internal int MaximumConcurrent =>
				Volatile.Read(ref maximumConcurrent);

			public void Export(MetricsSnapshot snapshot)
			{
				int active = Interlocked.Increment(ref concurrent);
				UpdateMaximum(active);
				try
				{
					Interlocked.Increment(ref count);
					OnExport?.Invoke();
					if (Interlocked.Decrement(
						ref FailuresRemaining) >= 0)
					{
						throw new InvalidOperationException("expected");
					}
				}
				finally
				{
					Interlocked.Decrement(ref concurrent);
					exported.Set();
				}
			}

			internal void WaitForCount(int expected)
			{
				DateTime deadline =
					DateTime.UtcNow + TimeSpan.FromSeconds(5);

				while (Count < expected)
				{
					TimeSpan remaining = deadline - DateTime.UtcNow;
					if (remaining <= TimeSpan.Zero ||
						!exported.Wait(remaining))
					{
						Assert.Fail(
							$"Expected {expected} exports, observed {Count}.");
					}
					exported.Reset();
				}
			}

			private void UpdateMaximum(int active)
			{
				int observed;
				do
				{
					observed = Volatile.Read(
						ref maximumConcurrent);
					if (active <= observed)
					{
						return;
					}
				}
				while (Interlocked.CompareExchange(
					ref maximumConcurrent,
					active,
					observed) != observed);
			}
		}

		private sealed class BlockingRollbackListener
			: IMetricsListener
		{
			private int disableCount;
			internal readonly ManualResetEventSlim DisableEntered =
				new(false);
			internal readonly ManualResetEventSlim DisableRelease =
				new(false);
			internal int EnableCount;
			internal int NodeCloseCount;

			public void OnEnable(
				Cluster cluster,
				MetricsPolicy policy)
			{
				Interlocked.Increment(ref EnableCount);
			}

			public void OnSnapshot(Cluster cluster)
			{
			}

			public void OnNodeClose(Node node)
			{
				Interlocked.Increment(ref NodeCloseCount);
			}

			public void OnDisable(Cluster cluster)
			{
				if (Interlocked.Increment(ref disableCount) == 1)
				{
					DisableEntered.Set();
					DisableRelease.Wait();
					throw new InvalidOperationException("expected");
				}
			}
		}

		private sealed class EmptyMetricsListener : IMetricsListener
		{
			public void OnEnable(Cluster cluster, MetricsPolicy policy)
			{
			}

			public void OnSnapshot(Cluster cluster)
			{
			}

			public void OnNodeClose(Node node)
			{
			}

			public void OnDisable(Cluster cluster)
			{
			}
		}

		private sealed class CountingMetricsListener : IMetricsListener
		{
			internal int EnableCount { get; private set; }

			public void OnEnable(Cluster cluster, MetricsPolicy policy)
			{
				EnableCount++;
			}

			public void OnSnapshot(Cluster cluster)
			{
			}

			public void OnNodeClose(Node node)
			{
			}

			public void OnDisable(Cluster cluster)
			{
			}
		}

		private sealed class ThrowingEnableListener : IMetricsListener
		{
			public void OnEnable(Cluster cluster, MetricsPolicy policy) =>
				throw new InvalidOperationException("Expected metrics listener failure");

			public void OnSnapshot(Cluster cluster)
			{
			}

			public void OnNodeClose(Node node)
			{
			}

			public void OnDisable(Cluster cluster)
			{
			}
		}

		private sealed class CountingExporter : IMetricsExporter
		{
			private readonly ManualResetEventSlim exported = new(false);
			private int count;

			internal int Count => Volatile.Read(ref count);
			internal MetricsSnapshot LastSnapshot { get; private set; }

			public void Export(MetricsSnapshot snapshot)
			{
				LastSnapshot = snapshot;
				Interlocked.Increment(ref count);
				exported.Set();
			}

			internal bool WaitForCount(int expected, TimeSpan timeout)
			{
				DateTime deadline = DateTime.UtcNow + timeout;

				while (Count < expected)
				{
					TimeSpan remaining = deadline - DateTime.UtcNow;

					if (remaining <= TimeSpan.Zero || !exported.Wait(remaining))
					{
						return false;
					}
					exported.Reset();
				}
				return true;
			}
		}

		private sealed class ThrowingExporter : IMetricsExporter
		{
			private int count;

			internal int Count => Volatile.Read(ref count);

			public void Export(MetricsSnapshot snapshot)
			{
				Interlocked.Increment(ref count);
				throw new InvalidOperationException("expected");
			}
		}

		private sealed class OwnedExporter : IMetricsExporter, IDisposable
		{
			private readonly string name;
			private readonly List<string> calls;

			internal MetricsSnapshot Snapshot { get; private set; }
			internal bool Disposed { get; private set; }

			internal OwnedExporter(string name, List<string> calls)
			{
				this.name = name;
				this.calls = calls;
			}

			public void Export(MetricsSnapshot snapshot)
			{
				Snapshot = snapshot;
				calls.Add(name);
			}

			public void Dispose()
			{
				Disposed = true;
			}
		}

		private sealed class FilePayloadExporter : IMetricsExporter
		{
			internal MetricsSnapshot Snapshot { get; private set; }

			public void Export(MetricsSnapshot snapshot)
			{
				Snapshot = snapshot;
			}
		}

		private sealed class ReentrantExporter : IMetricsExporter
		{
			private readonly IAerospikeClient client;
			internal readonly ManualResetEventSlim Completed = new(false);
			internal Exception LifecycleException;
			internal MetricsSnapshot PullSnapshot;

			internal ReentrantExporter(IAerospikeClient client)
			{
				this.client = client;
			}

			public void Export(MetricsSnapshot snapshot)
			{
				PullSnapshot = client.GetMetricsSnapshot();

				try
				{
					client.DisableMetrics();
				}
				catch (Exception e)
				{
					LifecycleException = e;
				}
				Completed.Set();
			}
		}

		private sealed class BlockingExporter : IMetricsExporter
		{
			internal readonly ManualResetEventSlim Entered = new(false);
			internal readonly ManualResetEventSlim Release = new(false);
			private int count;

			internal int Count => Volatile.Read(ref count);

			public void Export(MetricsSnapshot snapshot)
			{
				Interlocked.Increment(ref count);
				Entered.Set();
				Release.Wait();
			}
		}

		/// <summary>
		/// Replaces the writer factory of a manager. The writer goes to a temp directory, so a
		/// test never writes a metrics file in the working directory.
		/// </summary>
		private sealed class WriterRecorder : IDisposable
		{
			private readonly string dir = Path.Combine(
				Path.GetTempPath(),
				$"as-metrics-stub-{Guid.NewGuid():N}");

			internal List<string> Dirs { get; } = new();

			internal int WriteCount
			{
				get
				{
					if (!Directory.Exists(dir))
					{
						return 0;
					}

					return Directory.GetFiles(dir, "metrics-*.log")
						.SelectMany(File.ReadAllLines)
						.Count(line => !line.Contains(" header(2) "));
				}
			}

			internal MetricsWriter Create(
				string reportDir,
				long limit,
				int columns,
				int shift)
			{
				Dirs.Add(reportDir);
				return new MetricsWriter(dir, limit, columns, shift);
			}

			public void Dispose()
			{
				if (Directory.Exists(dir))
				{
					Directory.Delete(dir, true);
				}
			}
		}

		/// <summary>
		/// An exporter that fails by the cycle number that the test sets. It records the cycle of
		/// every call and the cycles whose snapshot holds a departed line of the tracked node.
		/// </summary>
		private sealed class ScriptedExporter : IMetricsExporter
		{
			private readonly Func<int, bool> fails;
			private readonly string trackedName;

			internal int Cycle;
			internal bool LastSucceeded;
			internal List<int> Calls { get; } = new();
			internal List<int> CyclesWithTrackedDeparted { get; } = new();

			internal ScriptedExporter(Func<int, bool> fails, string trackedName = null)
			{
				this.fails = fails;
				this.trackedName = trackedName;
			}

			public void Export(MetricsSnapshot snapshot)
			{
				Calls.Add(Cycle);

				if (trackedName != null &&
					snapshot.NodesDeparted.Any(item => item.Name == trackedName))
				{
					CyclesWithTrackedDeparted.Add(Cycle);
				}
				LastSucceeded = !fails(Cycle);

				if (!LastSucceeded)
				{
					throw new InvalidOperationException("expected");
				}
			}
		}

		/// <summary>
		/// One call of a <see cref="DepartureRecorder"/>: the cycle, the departed names in the
		/// snapshot, the truncation flag, and whether the call succeeded.
		/// </summary>
		private sealed record DepartureCall(
			int Cycle,
			string[] Names,
			bool Truncated,
			bool Succeeded);

		/// <summary>
		/// An exporter that records the departed nodes of each snapshot. It fails while
		/// <see cref="Fail"/> is true. A test can set <see cref="Entered"/> and
		/// <see cref="Release"/> to hold each call until the test sets <see cref="Release"/>.
		/// </summary>
		private sealed class DepartureRecorder : IMetricsExporter
		{
			internal bool Fail;
			internal int Cycle;
			internal ManualResetEventSlim Entered;
			internal ManualResetEventSlim Release;
			internal List<DepartureCall> Calls { get; } = new();

			public void Export(MetricsSnapshot snapshot)
			{
				Calls.Add(new DepartureCall(
					Cycle,
					snapshot.NodesDeparted.Select(item => item.Name).ToArray(),
					snapshot.NodesDepartedPossiblyTruncated,
					!Fail));

				if (Release != null)
				{
					Entered.Set();
					Release.Wait();
				}

				if (Fail)
				{
					throw new InvalidOperationException("expected");
				}
			}

			/// <summary>
			/// The lines of the name in the calls that succeeded.
			/// </summary>
			internal int Lines(string name) => Calls
				.Where(call => call.Succeeded)
				.Sum(call => call.Names.Count(item => item == name));

			/// <summary>
			/// The lines of the name in every call, also the failed ones.
			/// </summary>
			internal int Offered(string name) => Calls
				.Sum(call => call.Names.Count(item => item == name));

			internal int[] CyclesWith(string name) => Calls
				.Where(call => call.Names.Contains(name))
				.Select(call => call.Cycle)
				.ToArray();
		}

		/// <summary>
		/// Runs export cycles by the reflection call of <c>ExportCycle</c>, so that no timer
		/// decides when a cycle runs.
		/// </summary>
		private sealed class CycleDriver
		{
			private static readonly MethodInfo ExportCycle = typeof(MetricsManager).GetMethod(
				"ExportCycle",
				BindingFlags.Instance | BindingFlags.NonPublic);

			private readonly MetricsManager manager;
			private int cycle;

			internal CycleDriver(MetricsManager manager)
			{
				this.manager = manager;
			}

			internal void Run(int count, params DepartureRecorder[] recorders)
			{
				for (int i = 0; i < count; i++)
				{
					cycle++;

					foreach (DepartureRecorder recorder in recorders)
					{
						recorder.Cycle = cycle;
					}
					ExportCycle.Invoke(manager, null);
				}
			}
		}

		/// <summary>
		/// A client whose tend thread is stopped, so that a removed node stays removed and
		/// no tend call adds a node back. A node that is added back would remove its pending
		/// departed entry.
		/// </summary>
		private static ConfigClientScope CreateDepartureScope()
		{
			ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsTestState.StopTend(scope.Client.Cluster);
			return scope;
		}

		private static void RemoveNode(Cluster cluster, Node node)
		{
			MethodInfo removeNodes = typeof(Cluster).GetMethod(
				"RemoveNodes",
				BindingFlags.Instance | BindingFlags.NonPublic);
			removeNodes.Invoke(
				cluster,
				[new HashSet<Node>(ReferenceEqualityComparer.Instance) { node }]);
		}

		private static MetricsPolicy CustomPolicy(params IMetricsExporter[] exporters)
		{
			MetricsPolicy policy = new()
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			};

			foreach (IMetricsExporter exporter in exporters)
			{
				policy.AddExporter(exporter);
			}
			return policy;
		}

		/// <summary>
		/// A node name that is not in the node array leaves the store, as after a removal.
		/// </summary>
		private static void Depart(MetricsStore store, string name)
		{
			AddDeparture(store, name, "127.0.0.1", 3000, 0, metrics => metrics.AddOpened());
		}

		/// <summary>
		/// Count the departed lines of a node name in every metrics file of the directory. The
		/// files are read while a writer can still have them open.
		/// </summary>
		private static int CountDepartedLines(string reportDir, string name)
		{
			int count = 0;

			foreach (string path in Directory.GetFiles(reportDir, "metrics-*.log"))
			{
				using FileStream stream = new(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
				using StreamReader reader = new(stream);
				count += reader.ReadToEnd()
					.Split('\n')
					.Count(line => line.Contains(" node[" + name + ","));
			}
			return count;
		}

		private static IMetricsExporter[] Registered(MetricsManager manager)
		{
			FieldInfo field = typeof(MetricsManager).GetField(
				"registeredExporters",
				BindingFlags.Instance | BindingFlags.NonPublic);
			return (IMetricsExporter[])field.GetValue(manager);
		}

		private static MetricsManager.ExporterSlot[] Slots(MetricsManager manager)
		{
			FieldInfo field = typeof(MetricsManager).GetField(
				"slots",
				BindingFlags.Instance | BindingFlags.NonPublic);
			return (MetricsManager.ExporterSlot[])field.GetValue(manager);
		}

		private static int SlotMapCount(MetricsManager manager)
		{
			FieldInfo field = typeof(MetricsManager).GetField(
				"slotsByExporter",
				BindingFlags.Instance | BindingFlags.NonPublic);
			return ((System.Collections.ICollection)field.GetValue(manager)).Count;
		}

		private const string FastTendYaml = """
			version: 1.2.0
			dynamic:
			  client:
			    tend_interval: 250
			""";

		private static string FileOwnedYaml(string exportInterval)
		{
			return $"""
				version: 1.2.0
				dynamic:
				  client:
				    tend_interval: 5000
				  metrics:
				    enabled: true
				    export_interval: {exportInterval}
				""";
		}

		[TestMethod]
		public void MetricsAddExporterWhileOffRegistersWithoutStartingMetrics()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			CountingExporter exporter = new();

			scope.Client.AddMetricsExporter(exporter);

			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);
			Assert.IsNull(manager.Reporter);
			Assert.AreEqual(0, exporter.Count);

			scope.Client.EnableMetrics(OmittedExporterPolicy());

			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
			Assert.AreEqual(0, recorder.Dirs.Count);
		}

		[TestMethod]
		public void MetricsAddExporterWhileOnStartsExportAtNextInterval()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			CountingExporter exporter = new();
			MetricsPolicy policy = OmittedExporterPolicy();
			policy.ExportInterval = TimeSpan.FromMilliseconds(40);

			scope.Client.EnableMetrics(policy);

			IMetricsExporter[] before = Targets(manager);
			Assert.AreEqual(1, before.Length);
			Assert.IsInstanceOfType<MetricsWriter>(before[0]);

			scope.Client.AddMetricsExporter(exporter);

			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
			Assert.IsNull(manager.FileWriter);
			Assert.IsTrue(exporter.WaitForCount(1, TimeSpan.FromSeconds(5)));
		}

		[TestMethod]
		public void MetricsAddExporterWithExplicitReportDirKeepsFileWriter()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			CountingExporter exporter = new();
			MetricsPolicy policy = OmittedExporterPolicy();
			policy.SetReportDir(Path.Combine(Path.GetTempPath(), $"as-metrics-q3-{Guid.NewGuid():N}"));

			scope.Client.EnableMetrics(policy);
			scope.Client.AddMetricsExporter(exporter);

			IMetricsExporter[] targets = Targets(manager);
			Assert.AreEqual(2, targets.Length);
			Assert.AreSame(exporter, targets[0]);
			Assert.IsNotNull(manager.FileWriter);
			Assert.AreSame(manager.FileWriter, targets[1]);
		}

		[TestMethod]
		public void MetricsAddExporterIsIgnoredByExplicitNoneAndFileModes()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			CountingExporter exporter = new();

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.None,
				ExportInterval = TimeSpan.FromHours(1)
			});
			scope.Client.AddMetricsExporter(exporter);
			Assert.AreEqual(0, Targets(manager).Length);

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.File,
				ExportInterval = TimeSpan.FromHours(1)
			});
			IMetricsExporter[] fileTargets = Targets(manager);
			Assert.AreEqual(1, fileTargets.Length);
			Assert.IsInstanceOfType<MetricsWriter>(fileTargets[0]);

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Exporter = MetricsExporterMode.Custom,
				ExportInterval = TimeSpan.FromHours(1)
			});
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
		}

		[TestMethod]
		public void MetricsAddExporterSurvivesDisableAndExplicitEnable()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			CountingExporter exporter = new();
			CountingExporter policyExporter = new();

			scope.Client.AddMetricsExporter(exporter);
			scope.Client.EnableMetrics(OmittedExporterPolicy());
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));

			scope.Client.DisableMetrics();
			scope.Client.EnableMetrics(CustomPolicy(policyExporter));
			CollectionAssert.AreEqual(
				new IMetricsExporter[] { policyExporter, exporter },
				Targets(manager));

			scope.Client.EnableMetrics(CustomPolicy());
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
		}

		[TestMethod]
		public void MetricsAddExporterWorksWhenFileOwnsStateAndSurvivesReload()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(FileOwnedYaml("40ms"));
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			CountingExporter exporter = new();

			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			Assert.AreEqual(
				MetricsExporterMode.None,
				scope.Client.Cluster.MetricsPolicy.ResolveExporterMode());

			scope.Client.AddMetricsExporter(exporter);

			Assert.AreEqual(
				MetricsExporterMode.Custom,
				scope.Client.Cluster.MetricsPolicy.ResolveExporterMode());
			Assert.IsTrue(exporter.WaitForCount(1, TimeSpan.FromSeconds(5)));

			scope.RewriteYaml(FileOwnedYaml("50ms"));
			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));

			scope.RewriteYaml(DisabledYaml);
			Assert.IsFalse(scope.Client.Cluster.MetricsEnabled);

			scope.RewriteYaml(FileOwnedYaml("50ms"));
			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
		}

		[TestMethod]
		public void MetricsAddExporterIgnoresDuplicateReferences()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			CountingExporter exporter = new();
			scope.Client.EnableMetrics(CustomPolicy());

			scope.Client.AddMetricsExporter(exporter);
			MetricsReporter reporter = manager.Reporter;
			Assert.IsNotNull(reporter);

			scope.Client.AddMetricsExporter(exporter);

			Assert.AreSame(reporter, manager.Reporter);
			Assert.AreEqual(1, Registered(manager).Length);
			Assert.AreEqual(1, Targets(manager).Length);
			Assert.AreEqual(1, SlotMapCount(manager));

			scope.Client.EnableMetrics(CustomPolicy(exporter));
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
		}

		[TestMethod]
		public void MetricsAddExporterRejectsNull()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);

			AerospikeException e = Assert.Throws<AerospikeException>(
				() => scope.Client.AddMetricsExporter(null));

			Assert.AreEqual(ResultCode.PARAMETER_ERROR, e.Result);
			StringAssert.Contains(e.Message, "Metrics exporter is required.");
			Assert.AreEqual(0, Registered(manager).Length);
		}

		[TestMethod]
		public void MetricsAddExporterKeepsPolicySettingsAndAppId()
		{
			using ConfigClientScope scope = ConfigClientScope.Create("""
				version: 1.2.0
				dynamic:
				  client:
				    app_id: q9-app
				    tend_interval: 5000
				  metrics:
				    enabled: true
				    latency_shift: 2
				    export_interval: 1h
				    labels:
				      region: q9
				""");
			Cluster cluster = scope.Client.Cluster;
			MetricsStore store = cluster.MetricsStore;
			MetricsPolicy beforePolicy = cluster.MetricsPolicy;
			MetricsSnapshot before = scope.Client.GetMetricsSnapshot();

			scope.Client.AddMetricsExporter(new CountingExporter());

			MetricsPolicy afterPolicy = cluster.MetricsPolicy;
			MetricsSnapshot after = scope.Client.GetMetricsSnapshot();
			Assert.AreSame(store, cluster.MetricsStore);
			Assert.AreEqual(2, afterPolicy.LatencyShift);
			Assert.AreEqual(beforePolicy.LatencyShift, afterPolicy.LatencyShift);
			Assert.AreEqual(beforePolicy.ExportInterval, afterPolicy.ExportInterval);
			CollectionAssert.AreEquivalent(
				beforePolicy.labels.ToList(),
				afterPolicy.labels.ToList());
			Assert.AreEqual("q9-app", before.AppId);
			Assert.AreEqual(before.AppId, after.AppId);
			CollectionAssert.AreEquivalent(
				before.Labels.ToList(),
				after.Labels.ToList());
			Assert.AreEqual("q9", after.Labels["region"]);
		}

		[TestMethod]
		public void MetricsAddExporterAfterCloseIsIgnoredWithWarning()
		{
			List<string> warnings = new();
			int testThreadId = Environment.CurrentManagedThreadId;
			ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			scope.Client.Close();
			Log.SetLevel(Log.Level.WARN);
			Log.SetCallback((level, message) =>
			{
				if (level == Log.Level.WARN &&
					Environment.CurrentManagedThreadId == testThreadId)
				{
					warnings.Add(message);
				}
			});

			try
			{
				scope.Client.AddMetricsExporter(new CountingExporter());

				Assert.AreEqual(1, warnings.Count);
				StringAssert.Contains(warnings[0], "AddMetricsExporter");
				Assert.IsNull(manager.Reporter);
				Assert.AreEqual(0, Registered(manager).Length);
			}
			finally
			{
				Log.SetCallback(null);
				Log.SetLevel(Log.Level.INFO);
				scope.Dispose();
			}
		}

		[TestMethod]
		public void MetricsAddExporterFromExporterCallbackIsRejected()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			AddingExporter adding = new(scope.Client);
			MetricsPolicy policy = CustomPolicy(adding);
			policy.ExportInterval = TimeSpan.FromMilliseconds(40);

			scope.Client.EnableMetrics(policy);

			Assert.IsTrue(adding.Completed.Wait(TimeSpan.FromSeconds(5)));
			AerospikeException e = Assert.IsInstanceOfType<AerospikeException>(adding.Failure);
			Assert.AreEqual(ResultCode.PARAMETER_ERROR, e.Result);
			Assert.AreEqual(0, Registered(manager).Length);
			scope.Client.DisableMetrics();
		}

		[TestMethod]
		public void MetricsAddExporterKeepsFailureStateOfExistingSlots()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			DepartureRecorder failing = new() { Fail = true };
			DepartureRecorder added = new();
			scope.Client.EnableMetrics(CustomPolicy(failing));
			CycleDriver driver = new(manager);

			driver.Run(3, failing);
			Assert.AreEqual(3, failing.Calls.Count);
			MetricsManager.ExporterSlot failingSlot = Slots(manager)[0];

			scope.Client.AddMetricsExporter(added);

			MetricsManager.ExporterSlot[] slots = Slots(manager);
			Assert.AreEqual(2, slots.Length);
			Assert.AreSame(failingSlot, slots[0]);
			Assert.AreNotSame(failingSlot, slots[1]);

			driver.Run(9, failing, added);
			Assert.AreEqual(3, failing.Calls.Count);
			Assert.AreEqual(9, added.Calls.Count);

			driver.Run(1, failing, added);
			Assert.AreEqual(4, failing.Calls.Count);
			Assert.AreEqual(10, added.Calls.Count);
		}

		[TestMethod]
		public void MetricsAddExporterGetsPendingDepartedEntries()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			Node node = scope.Client.Cluster.Nodes[0];
			string name = node.Name;
			DepartureRecorder working = new();
			DepartureRecorder failing = new() { Fail = true };
			DepartureRecorder added = new();
			scope.Client.EnableMetrics(CustomPolicy(working, failing));
			RemoveNode(scope.Client.Cluster, node);
			CycleDriver driver = new(manager);

			driver.Run(1, working, failing);
			Assert.AreEqual(1, working.Lines(name));

			scope.Client.AddMetricsExporter(added);
			driver.Run(1, working, failing, added);

			Assert.AreEqual(1, added.Lines(name));
			Assert.AreEqual(1, working.Lines(name));

			driver.Run(1, working, failing, added);
			Assert.AreEqual(1, added.Lines(name));
			Assert.AreEqual(1, working.Lines(name));
		}

		[TestMethod]
		public void MetricsAddExporterRollsBackWhenReporterStartFails()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			scope.Client.EnableMetrics(OmittedExporterPolicy());
			IMetricsExporter[] before = Targets(manager);
			Assert.AreEqual(1, before.Length);
			manager.ReporterStarter = _ => throw new InvalidOperationException("expected");
			CycleDriver driver = new(manager);
			int writes = recorder.WriteCount;

			Assert.Throws<InvalidOperationException>(
				() => scope.Client.AddMetricsExporter(new CountingExporter()));

			Assert.AreEqual(0, Registered(manager).Length);
			Assert.IsNotNull(manager.Reporter);
			CollectionAssert.AreEqual(before, Targets(manager));

			driver.Run(1);
			Assert.AreEqual(writes + 1, recorder.WriteCount);
		}

		[TestMethod]
		public void MetricsAddExporterRacingWithReloadKeepsRegistration()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(FileOwnedYaml("1h"));
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			CountingExporter[] exporters = Enumerable.Range(0, 8)
				.Select(_ => new CountingExporter())
				.ToArray();

			Task reload = Task.Run(() =>
			{
				for (int i = 0; i < 20; i++)
				{
					scope.RewriteYaml(FileOwnedYaml($"{i + 2}h"));
				}
			});
			Task add = Task.Run(() =>
			{
				foreach (CountingExporter exporter in exporters)
				{
					scope.Client.AddMetricsExporter(exporter);
					Thread.Sleep(5);
				}
			});

			Assert.IsTrue(Task.WaitAll([reload, add], TimeSpan.FromSeconds(60)));
			IMetricsExporter[] targets = Targets(manager);
			Assert.AreEqual(8, targets.Length);
			CollectionAssert.AreEquivalent(exporters, targets);
		}

		[TestMethod]
		public void MetricsAddExporterConcurrentCallsRegisterEachOnce()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			scope.Client.EnableMetrics(OmittedExporterPolicy());
			CountingExporter[] distinct = Enumerable.Range(0, 16)
				.Select(_ => new CountingExporter())
				.ToArray();
			CountingExporter shared = new();
			List<Task> tasks = new();

			foreach (CountingExporter exporter in distinct)
			{
				tasks.Add(Task.Run(() => scope.Client.AddMetricsExporter(exporter)));
			}

			for (int i = 0; i < 4; i++)
			{
				tasks.Add(Task.Run(() => scope.Client.AddMetricsExporter(shared)));
			}

			Assert.IsTrue(Task.WaitAll(tasks.ToArray(), TimeSpan.FromSeconds(60)));
			IMetricsExporter[] targets = Targets(manager);
			Assert.AreEqual(17, targets.Length);
			CollectionAssert.AreEquivalent(
				distinct.Cast<IMetricsExporter>().Append(shared).ToArray(),
				targets);
		}

		[TestMethod]
		public void MetricsPolicyBuildResolvesModernDefaultAfterRegistry()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(FileOwnedYaml("1h"));
			IConfigurationData data = ConfigTestHelpers
				.GetConfigProvider(scope.Client).ConfigurationData;
			CountingExporter exporter = new();

			MetricsPolicy empty = scope.Client.Cluster.BuildMetricsPolicy(new MetricsPolicy(), data);
			Assert.AreEqual(MetricsExporterMode.None, empty.Exporter);

			scope.Client.AddMetricsExporter(exporter);

			MetricsPolicy registered = scope.Client.Cluster.BuildMetricsPolicy(new MetricsPolicy(), data);
			Assert.IsTrue(registered.ExporterOmitted);
			Assert.AreEqual(MetricsExporterMode.Custom, registered.ResolveExporterMode());
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, registered.Exporters.ToArray());
		}

		[TestMethod]
		public void MetricsEnableWithoutAddKeepsPolicyAndSlotsUnchanged()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(QuietYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			CountingExporter first = new();
			CountingExporter second = new();
			CountingExporter third = new();

			scope.Client.EnableMetrics(CustomPolicy(first, second));

			CollectionAssert.AreEqual(
				new IMetricsExporter[] { first, second },
				scope.Client.Cluster.MetricsPolicy.Exporters.ToArray());
			Assert.AreEqual(2, SlotMapCount(manager));

			scope.Client.EnableMetrics(CustomPolicy(third));

			CollectionAssert.AreEqual(
				new IMetricsExporter[] { third },
				scope.Client.Cluster.MetricsPolicy.Exporters.ToArray());
			Assert.AreEqual(1, SlotMapCount(manager));
			CollectionAssert.AreEqual(new IMetricsExporter[] { third }, Targets(manager));
		}

		[TestMethod]
		public void MetricsAddExporterWithListenerPolicyRunsExporterAndListener()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(FastTendYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			SnapshotCountingListener listener = new();
			CountingExporter exporter = new();

			scope.Client.EnableMetrics(new MetricsPolicy
			{
				Listener = listener,
				Interval = 1,
				ExportInterval = TimeSpan.FromMilliseconds(40)
			});
			Assert.AreEqual(
				MetricsExporterMode.None,
				scope.Client.Cluster.MetricsPolicy.ResolveExporterMode());
			int snapshots = listener.SnapshotCount;

			scope.Client.AddMetricsExporter(exporter);

			Assert.AreEqual(
				MetricsExporterMode.Custom,
				scope.Client.Cluster.MetricsPolicy.ResolveExporterMode());
			CollectionAssert.AreEqual(new IMetricsExporter[] { exporter }, Targets(manager));
			Assert.IsTrue(exporter.WaitForCount(1, TimeSpan.FromSeconds(5)));
			Assert.IsTrue(SpinWait.SpinUntil(
				() => listener.SnapshotCount > snapshots,
				TimeSpan.FromSeconds(10)));
			Assert.AreEqual(1, listener.EnableCount);
		}

		[TestMethod]
		public void MetricsPolicyResolvesCustomWhenListenerAndExportersAreSet()
		{
			MetricsPolicy both = new() { Listener = new EmptyMetricsListener() };
			both.AddExporter(new CountingExporter());
			Assert.AreEqual(MetricsExporterMode.Custom, both.ResolveExporterMode());
			Assert.AreEqual(
				MetricsExporterMode.Custom,
				new MetricsPolicy(both).ResolveExporterMode());

			MetricsPolicy listenerOnly = new() { Listener = new EmptyMetricsListener() };
			Assert.AreEqual(MetricsExporterMode.None, listenerOnly.ResolveExporterMode());

			MetricsPolicy none = new(both) { Exporter = MetricsExporterMode.None };
			Assert.AreEqual(MetricsExporterMode.None, none.ResolveExporterMode());
			Assert.AreEqual(
				MetricsExporterMode.None,
				new MetricsPolicy(none).ResolveExporterMode());

			MetricsPolicy file = new(both) { Exporter = MetricsExporterMode.File };
			Assert.AreEqual(MetricsExporterMode.File, file.ResolveExporterMode());
			Assert.AreEqual(
				MetricsExporterMode.File,
				new MetricsPolicy(file).ResolveExporterMode());
		}

		[TestMethod]
		public void MetricsAddExporterWhileSlowExporterRunsDoesNotBlockAddOrTend()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			Node node = scope.Client.Cluster.Nodes[0];
			BlockingExporter gate = new();
			CountingExporter added = new();
			MetricsPolicy policy = CustomPolicy(gate);
			policy.ExportInterval = TimeSpan.FromMilliseconds(40);

			scope.Client.EnableMetrics(policy);

			try
			{
				Assert.IsTrue(gate.Entered.Wait(TimeSpan.FromSeconds(5)));
				MetricsReporter reporter = manager.Reporter;

				Task add = Task.Run(() => scope.Client.AddMetricsExporter(added));
				Assert.IsTrue(add.Wait(TimeSpan.FromSeconds(2)), "The add waited for the slow exporter.");

				Task remove = Task.Run(() => RemoveNode(scope.Client.Cluster, node));
				Assert.IsTrue(remove.Wait(TimeSpan.FromSeconds(2)), "A node removal waited for the add.");
				Assert.AreSame(reporter, manager.Reporter);

				int calls = gate.Count;
				gate.Release.Set();
				Assert.IsTrue(added.WaitForCount(1, TimeSpan.FromSeconds(5)));
				Assert.IsTrue(SpinWait.SpinUntil(
					() => gate.Count > calls,
					TimeSpan.FromSeconds(5)));
			}
			finally
			{
				gate.Release.Set();
				scope.Client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsAddExporterDuringExportCycleCountsForDepartedEntries()
		{
			using ConfigClientScope scope = CreateDepartureScope();
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			Node node = scope.Client.Cluster.Nodes[0];
			string name = node.Name;
			ManualResetEventSlim entered = new(false);
			ManualResetEventSlim release = new(false);
			DepartureRecorder slow = new() { Entered = entered, Release = release };
			DepartureRecorder added = new();
			scope.Client.EnableMetrics(CustomPolicy(slow));
			RemoveNode(scope.Client.Cluster, node);
			CycleDriver driver = new(manager);

			try
			{
				MetricsReporter reporter = manager.Reporter;
				Task cycle = Task.Run(() => driver.Run(1, slow, added));
				Assert.IsTrue(entered.Wait(TimeSpan.FromSeconds(5)));

				Task add = Task.Run(() => scope.Client.AddMetricsExporter(added));
				Assert.IsTrue(add.Wait(TimeSpan.FromSeconds(2)), "The add waited for the slow exporter.");
				Assert.AreSame(reporter, manager.Reporter, "The add did not take the fast path.");

				release.Set();
				Assert.IsTrue(cycle.Wait(TimeSpan.FromSeconds(5)));
				Assert.AreEqual(0, added.Calls.Count);
				Assert.AreEqual(1, slow.Lines(name));

				driver.Run(1, slow, added);
				Assert.AreEqual(1, added.Lines(name), "The new exporter missed the departed entry.");
				Assert.AreEqual(1, slow.Lines(name));

				driver.Run(1, slow, added);
				Assert.AreEqual(1, added.Lines(name));
				Assert.AreEqual(1, slow.Lines(name), "The first exporter got a repeat.");
			}
			finally
			{
				release.Set();
				scope.Client.DisableMetrics();
			}
		}

		[TestMethod]
		public void MetricsAddExporterWithListenerAndReportDirKeepsListenerAndFileWriter()
		{
			using WriterRecorder recorder = new();
			using ConfigClientScope scope = ConfigClientScope.Create(FastTendYaml);
			MetricsManager manager = GetMetricsManager(scope.Client.Cluster);
			manager.WriterFactory = recorder.Create;
			SnapshotCountingListener listener = new();
			CountingExporter exporter = new();
			MetricsPolicy policy = new()
			{
				Listener = listener,
				Interval = 1,
				ExportInterval = TimeSpan.FromMilliseconds(40)
			};
			policy.SetReportDir(Path.Combine(Path.GetTempPath(), $"as-metrics-q23-{Guid.NewGuid():N}"));

			scope.Client.EnableMetrics(policy);
			Assert.IsNull(manager.FileWriter);
			Assert.AreEqual(0, Targets(manager).Length);
			int snapshots = listener.SnapshotCount;

			scope.Client.AddMetricsExporter(exporter);

			IMetricsExporter[] targets = Targets(manager);
			Assert.AreEqual(2, targets.Length);
			Assert.AreSame(exporter, targets[0]);
			Assert.IsNotNull(manager.FileWriter);
			Assert.AreSame(manager.FileWriter, targets[1]);
			Assert.IsTrue(exporter.WaitForCount(1, TimeSpan.FromSeconds(5)));
			Assert.IsTrue(SpinWait.SpinUntil(
				() => listener.SnapshotCount > snapshots,
				TimeSpan.FromSeconds(10)));
			Assert.AreEqual(1, listener.EnableCount);
		}

		private sealed class AddingExporter : IMetricsExporter
		{
			private readonly AerospikeClient client;
			internal readonly ManualResetEventSlim Completed = new(false);
			internal Exception Failure;

			internal AddingExporter(AerospikeClient client)
			{
				this.client = client;
			}

			public void Export(MetricsSnapshot snapshot)
			{
				if (Completed.IsSet)
				{
					return;
				}

				try
				{
					client.AddMetricsExporter(new CountingExporter());
				}
				catch (Exception e)
				{
					Failure = e;
				}
				Completed.Set();
			}
		}

		private sealed class SnapshotCountingListener : IMetricsListener
		{
			private int snapshotCount;
			private int enableCount;

			internal int SnapshotCount => Volatile.Read(ref snapshotCount);
			internal int EnableCount => Volatile.Read(ref enableCount);

			public void OnEnable(Cluster cluster, MetricsPolicy policy) =>
				Interlocked.Increment(ref enableCount);

			public void OnSnapshot(Cluster cluster) =>
				Interlocked.Increment(ref snapshotCount);

			public void OnNodeClose(Node node)
			{
			}

			public void OnDisable(Cluster cluster)
			{
			}
		}

		private sealed class RecoveringExporter : IMetricsExporter
		{
			private int count;
			internal readonly ManualResetEventSlim Recovered = new(false);
			internal int Count => Volatile.Read(ref count);

			public void Export(MetricsSnapshot snapshot)
			{
				int current = Interlocked.Increment(ref count);

				if (current <= 3)
				{
					throw new InvalidOperationException("expected");
				}
				Recovered.Set();
			}
		}
	}
}
