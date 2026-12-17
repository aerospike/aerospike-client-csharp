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

namespace Aerospike.Test
{
	[TestClass]
	public class TestConfigLoadYaml : TestSync
	{
		[TestMethod]
		public void ConfigLoadGoodYaml()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.GoodConfigYaml);
			AerospikeClient configClient = scope.Client;

			IConfigProvider provider = ConfigTestHelpers.GetConfigProvider(configClient);
			Assert.IsNotNull(provider);
			Assert.IsNotNull(provider.ConfigurationData);

			ClientPolicy clientPolicy = ConfigTestHelpers.GetClientPolicy(configClient);
			Assert.AreEqual("config_test_app", clientPolicy.AppId);
			Assert.AreEqual(42, clientPolicy.maxConnsPerNode);
			Assert.AreEqual(3, clientPolicy.minConnsPerNode);

			Policy readPolicy = ConfigTestHelpers.GetMergedReadPolicy(configClient);
			Assert.AreEqual(Replica.PREFER_RACK, readPolicy.replica);
			Assert.AreEqual(20, readPolicy.maxRetries);
			Assert.AreEqual(750, readPolicy.socketTimeout);

			BatchPolicy batchPolicy = ConfigTestHelpers.GetMergedBatchPolicy(configClient);
			Assert.AreEqual(10, batchPolicy.maxConcurrentThreads);
			Assert.IsTrue(batchPolicy.allowInline);

			WritePolicy writePolicy = ConfigTestHelpers.GetMergedWritePolicy(configClient);
			Assert.IsTrue(writePolicy.durableDelete);

			Assert.IsFalse(configClient.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void ConfigLoadInvalidYaml()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.InvalidYaml);
			Assert.IsNull(ConfigTestHelpers.GetConfigProvider(scope.Client));
		}

		[TestMethod]
		public void ConfigLoadVersion10Rejects11Field()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.Version10With11FieldYaml);
			Assert.IsNull(ConfigTestHelpers.GetConfigProvider(scope.Client));
		}

		[TestMethod]
		public void ConfigLoadVersion11AcceptsErrorDetailVerbosity()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.Version11WithErrorDetailYaml);
			IConfigProvider provider = ConfigTestHelpers.GetConfigProvider(scope.Client);

			Assert.IsNotNull(provider);
			Assert.AreEqual(2, provider.ConfigurationData.dynamicConfig.read.error_detail_verbosity);
			Assert.AreEqual(3, provider.ConfigurationData.dynamicConfig.write.error_detail_verbosity);
			Assert.AreEqual(11, ConfigTestHelpers.GetClientPolicy(scope.Client).maxConnsPerNode);
		}

		[TestMethod]
		public void ConfigReloadUpdatesDynamicPolicy()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.ReloadInitialYaml);
			AerospikeClient configClient = scope.Client;

			Assert.AreEqual(10, ConfigTestHelpers.GetMergedReadPolicy(configClient).maxRetries);
			Assert.AreEqual("reload_test", ConfigTestHelpers.GetClientPolicy(configClient).AppId);

			scope.RewriteYaml(ConfigTestHelpers.ReloadUpdatedYaml);
			ConfigTestHelpers.WaitForReadMaxRetries(configClient, 33);

			Assert.AreEqual("reload_test_updated", ConfigTestHelpers.GetClientPolicy(configClient).AppId);
		}

		[TestMethod]
		public void ConfigReloadRejectsTendIntervalAboveConfigInterval()
		{
			using ConfigClientScope scope =
				ConfigClientScope.Create(ConfigTestHelpers.ReloadInitialYaml);
			AerospikeClient configClient = scope.Client;

			Assert.Throws<TargetInvocationException>(() =>
				scope.RewriteYaml(ConfigTestHelpers.ReloadInvalidTendIntervalYaml));

			Assert.AreEqual(
				10,
				ConfigTestHelpers.GetMergedReadPolicy(configClient).maxRetries);
			Assert.AreEqual(
				"reload_test",
				ConfigTestHelpers.GetClientPolicy(configClient).AppId);
		}

		[TestMethod]
		public void ConfigReloadRemovesDynamicSection()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.ReloadInitialYaml);
			AerospikeClient configClient = scope.Client;

			Assert.IsNotNull(ConfigTestHelpers.GetConfigProvider(configClient).ConfigurationData);
			Assert.AreEqual(10, ConfigTestHelpers.GetMergedReadPolicy(configClient).maxRetries);

			scope.RewriteYaml(ConfigTestHelpers.ReloadRemoveDynamicYaml);
			ConfigTestHelpers.WaitForConfigurationDataNull(configClient);

			Assert.IsNull(ConfigTestHelpers.GetConfigProvider(configClient).ConfigurationData);
		}

		[TestMethod]
		public void ConfigMetricsAutoEnableFromYaml()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.MetricsEnabledYaml);

			Assert.IsTrue(scope.Client.Cluster.MetricsEnabled);
		}

		[TestMethod]
		public void ConfigLoadVersion12Metrics()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.MetricsVersion12Yaml);
			IConfigProvider provider = ConfigTestHelpers.GetConfigProvider(scope.Client);
			Assert.IsNotNull(provider);
			IConfigurationData data = provider.ConfigurationData;

			Assert.IsFalse(data.dynamicConfig.metrics.enabled.Value);
			Assert.IsTrue(data.dynamicConfig.metrics.extended.operational.enabled.Value);
			Assert.AreEqual("microseconds", data.dynamicConfig.metrics.extended.operational.latency_unit);
			Assert.AreEqual((ulong)100, data.dynamicConfig.metrics.extended.operational.sampler.range.Value);
			Assert.AreEqual((ulong)25, data.dynamicConfig.metrics.extended.operational.sampler.threshold.Value);
			Assert.IsTrue(data.dynamicConfig.metrics.extended.usage.enabled.Value);
			Assert.AreEqual("500ms", data.dynamicConfig.metrics.export_interval);
			Assert.AreEqual("custom", data.dynamicConfig.metrics.exporter);
			Assert.AreEqual("metrics-output", data.dynamicConfig.metrics.report_dir);
			Assert.AreEqual("2mb", data.dynamicConfig.metrics.report_size_limit);
		}

		[TestMethod]
		public void ConfigLoadVersion11Rejects12MetricsField()
		{
			using ConfigClientScope scope = ConfigClientScope.Create(ConfigTestHelpers.MetricsVersion11With12FieldYaml);
			Assert.IsNull(ConfigTestHelpers.GetConfigProvider(scope.Client));
		}

		[TestMethod]
		public void ConfigAsyncStaticMaxConnections()
		{
			using ConfigAsyncClientScope scope = ConfigAsyncClientScope.Create(ConfigTestHelpers.AsyncStaticConfigYaml);
			IConfigProvider provider = ConfigTestHelpers.GetConfigProvider(scope.Client);

			Assert.IsNotNull(provider?.ConfigurationData);
			Assert.AreEqual(55, provider.ConfigurationData.staticConfig.client.async_max_connections_per_node);
			Assert.AreEqual(55, ConfigTestHelpers.GetAsyncMaxConnsPerNode(scope.Client));
		}

		[TestMethod]
		public void AsyncClientGetClientPolicyReflectsReload()
		{
			// asyncMaxCommands is not YAML-managed, so a reload must keep it.
			using ConfigAsyncClientScope scope = ConfigAsyncClientScope.Create(
				"""
				version: 1.0.0
				dynamic:
				  client:
				    timeout: 4000
				""",
				policy => policy.asyncMaxCommands = 123);
			Assert.AreEqual(4000, scope.Client.GetClientPolicy().timeout);
			Assert.AreEqual(123, scope.Client.GetClientPolicy().asyncMaxCommands);
			Assert.AreEqual(123, ((AsyncCluster)scope.Client.Cluster).maxCommands);

			scope.RewriteYaml("""
				version: 1.0.0
				dynamic:
				  client:
				    timeout: 4500
				""");

			AsyncClientPolicy reloaded =
				scope.Client.GetClientPolicy() as AsyncClientPolicy;
			Assert.IsNotNull(reloaded, "GetClientPolicy() must stay an AsyncClientPolicy");
			Assert.AreEqual(4500, reloaded.timeout);
			Assert.AreEqual(123, reloaded.asyncMaxCommands);
			// The cluster runtime keeps the value that it read at construction.
			Assert.AreEqual(123, ((AsyncCluster)scope.Client.Cluster).maxCommands);
		}

		[TestMethod]
		public void AsyncClientReloadDropsRemovedDynamicKey()
		{
			// A reload starts from the construction policy, so a dynamic key that a later
			// file drops returns to the value of the user's policy (SuiteHelpers.timeout).
			using ConfigAsyncClientScope scope = ConfigAsyncClientScope.Create(
				"""
				version: 1.0.0
				dynamic:
				  client:
				    timeout: 4000
				""",
				policy => policy.asyncMaxCommands = 123);
			AsyncCluster cluster = (AsyncCluster)scope.Client.Cluster;
			Assert.AreEqual(4000, scope.Client.GetClientPolicy().timeout);
			Assert.AreEqual(4000, cluster.connectionTimeout);

			// Dynamic section stays, the key is dropped.
			scope.RewriteYaml("""
				version: 1.0.0
				dynamic:
				  client:
				    app_id: async_reload_test
				""");
			AssertAsyncPolicy(scope.Client, cluster, SuiteHelpers.timeout);

			scope.RewriteYaml("""
				version: 1.0.0
				dynamic:
				  client:
				    timeout: 4200
				""");
			AssertAsyncPolicy(scope.Client, cluster, 4200);

			// The whole dynamic section is dropped.
			scope.RewriteYaml(ConfigTestHelpers.ReloadRemoveDynamicYaml);
			AssertAsyncPolicy(scope.Client, cluster, SuiteHelpers.timeout);
		}

		private static void AssertAsyncPolicy(AsyncClient client, AsyncCluster cluster, int timeout)
		{
			AsyncClientPolicy policy = client.GetClientPolicy() as AsyncClientPolicy;
			Assert.IsNotNull(policy);
			Assert.AreEqual(timeout, policy.timeout);
			Assert.AreEqual(timeout, cluster.connectionTimeout);
			Assert.AreEqual(123, policy.asyncMaxCommands);
		}

		[TestMethod]
		public void ConfigMissingFile()
		{
			string previousConfigUrl = Environment.GetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL");
			string missingPath = Path.Combine(Path.GetTempPath(), $"as-missing-{Guid.NewGuid():N}.yaml");
			Environment.SetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL", new Uri(missingPath).AbsoluteUri);

			try
			{
				AerospikeClient configClient = new(ConfigClientScope.CreateClientPolicy(), SuiteHelpers.hosts);
				try
				{
					Assert.IsNull(ConfigTestHelpers.GetConfigProvider(configClient));
				}
				finally
				{
					configClient.Close();
				}
			}
			finally
			{
				Environment.SetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL", previousConfigUrl);
			}
		}
	}
}
