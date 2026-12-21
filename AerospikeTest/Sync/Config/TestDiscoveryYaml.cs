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
using System.Reflection;
using System.Threading;
using Aerospike.Client;
using Aerospike.Client.Config;

namespace Aerospike.Test
{
	[TestClass]
	public class TestDiscoveryYaml
	{
		private string previousConfigUrl;

		[TestInitialize]
		public void SetUp()
		{
			previousConfigUrl = Environment.GetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL");
		}

		[TestCleanup]
		public void TearDown()
		{
			Environment.SetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL", previousConfigUrl);
		}

		private static ClientPolicy OfflinePolicy()
		{
			ClientPolicy policy = ConfigClientScope.CreateClientPolicy();
			policy.failIfNotConnected = false;
			policy.timeout = 100;
			return policy;
		}

		private static (AerospikeClient client, string path) Open(string yaml, ClientPolicy code = null)
		{
			string path = Path.Combine(Path.GetTempPath(), $"as-discovery-{Guid.NewGuid():N}.yaml");
			File.WriteAllText(path, yaml);
			Environment.SetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL", new Uri(path).AbsoluteUri);
			AerospikeClient client = new(code ?? OfflinePolicy(), new Host("127.0.0.1", 1));
			return (client, path);
		}

		private static void Close(AerospikeClient client, string path)
		{
			client?.Close();

			if (path != null && File.Exists(path))
			{
				File.Delete(path);
			}
		}

		[TestMethod]
		public void PortMapBuildsPortMapTranslator()
		{
			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    translation:
				      provider: port-map
				      port_map:
				        "10.0.0.1:3000": "lb.example.com:30001"
				        "[2001:db8::1]:3000": "lb.example.com:30002"
				        BB9020011AC4202: "lb.example.com:30003"
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
				Assert.IsInstanceOfType(policy.addressTranslator, typeof(PortMapAddressTranslator));

				Host mapped = policy.addressTranslator.Translate(
					new Endpoint("X", null, "10.0.0.1", 3000, Endpoint.SourceList.STANDARD));
				Assert.AreEqual("lb.example.com", mapped.name);
				Assert.AreEqual(30001, mapped.port);

				mapped = policy.addressTranslator.Translate(
					new Endpoint("BB9020011AC4202", null, "10.0.0.9", 3000, Endpoint.SourceList.STANDARD));
				Assert.AreEqual(30003, mapped.port);
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void StaticMapAndPassThroughAndMergePolicy()
		{
			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: static
				      merge_policy: replace
				      refresh_interval_ms: 60000
				      tend_refresh_deadline_ms: 200
				      execution_mode: tend
				      refresh_timeout_ms: 5000
				    translation:
				      provider: pass-through
				      on_miss: strict
				    use_services_alternate: true
				    ip_map:
				      10.0.0.1: 192.168.1.1
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
				Assert.IsNull(policy.seedCandidateProvider);
				Assert.AreEqual(SeedMergePolicy.REPLACE, policy.seedMergePolicy);
				Assert.AreEqual(60000, policy.discoveryRefreshIntervalMs);
				Assert.AreEqual(200, policy.discoveryTendRefreshDeadlineMs);
				Assert.AreEqual(DiscoveryExecutionMode.TEND, policy.discoveryExecutionMode);
				Assert.AreEqual(5000, policy.discoveryRefreshTimeoutMs);
				Assert.AreSame(PassThroughAddressTranslator.Instance, policy.addressTranslator);
				Assert.AreEqual(TranslationMissMode.STRICT, policy.translationOnMiss);
				Assert.IsTrue(policy.useServicesAlternate);
				Assert.AreEqual("192.168.1.1", policy.ipMap["10.0.0.1"]);
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void StaticMapBuildsTranslator()
		{
			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    translation:
				      provider: static-map
				      static_map:
				        10.0.0.1: 192.168.1.1
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
				Assert.IsInstanceOfType(policy.addressTranslator, typeof(StaticMapAddressTranslator));
				Host mapped = policy.addressTranslator.Translate(
					new Endpoint("BB9", null, "10.0.0.1", 3000, Endpoint.SourceList.STANDARD));
				Assert.AreEqual("192.168.1.1", mapped.name);
				Assert.AreEqual(3000, mapped.port);
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void DnsProviderBuildsDnsSeedProvider()
		{
			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: dns
				      refresh_interval_ms: 30000
				      tend_refresh_deadline_ms: 100
				      dns:
				        names:
				          - seeds.example.com
				        port: 3100
				        timeout_ms: 50
				        servers:
				          - 127.0.0.1
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
				Assert.IsInstanceOfType(policy.seedCandidateProvider, typeof(DnsSeedCandidateProvider));
				DnsSeedCandidateProvider dns = (DnsSeedCandidateProvider)policy.seedCandidateProvider;
				Assert.AreEqual(3100, dns.Port);
				Assert.AreEqual(50, dns.Timeout);
				Assert.AreEqual(1, dns.Names.Count);
				Assert.AreEqual("seeds.example.com", dns.Names[0]);
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void DnsRecordTypeAcceptsUpperAndMixedCase()
		{
			(string yamlType, DnsSeedCandidateProvider.RecordType expected)[] cases =
			[
				("A", DnsSeedCandidateProvider.RecordType.A),
				("SRV", DnsSeedCandidateProvider.RecordType.SRV),
				("Srv", DnsSeedCandidateProvider.RecordType.SRV)
			];

			foreach ((string yamlType, DnsSeedCandidateProvider.RecordType expected) in cases)
			{
				string yaml = $"""
					version: 1.2.0
					static:
					  client:
					    discovery:
					      provider: dns
					      dns:
					        record_type: {yamlType}
					        names:
					          - seeds.example.com
					        servers:
					          - 127.0.0.1
					dynamic:
					  client:
					    tend_interval: 1000
					""";

				(AerospikeClient client, string path) = Open(yaml);

				try
				{
					ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
					DnsSeedCandidateProvider dns = (DnsSeedCandidateProvider)policy.seedCandidateProvider;
					Assert.AreEqual(expected, dns.Type, yamlType);
				}
				finally
				{
					Close(client, path);
				}
			}
		}

		/// <summary>
		/// Conformance aws-tags/dns client.yaml files are static-only (no dynamic section).
		/// Missing dynamic must not discard static discovery.
		/// </summary>
		[TestMethod]
		public void StaticOnlyYamlAppliesDiscovery()
		{
			// No dynamic: section — same shape as conformance aws-tags/dns client.yaml.
			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: aws-tags
				      execution_mode: thread
				      refresh_timeout_ms: 1000
				      aws:
				        region: us-east-1
				        filters:
				          - name: tag:aerospike-cluster
				            values:
				              - prod-a
				        port: 4710
				        timeout_ms: 80
				        endpoint: http://127.0.0.1:59999
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				Assert.IsNotNull(ConfigTestHelpers.GetConfigProvider(client));
				Assert.IsNotNull(ConfigTestHelpers.GetConfigProvider(client).ConfigurationData);
				ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
				Assert.IsInstanceOfType(policy.seedCandidateProvider, typeof(AwsEc2TagSeedCandidateProvider));
				AwsEc2TagSeedCandidateProvider aws = (AwsEc2TagSeedCandidateProvider)policy.seedCandidateProvider;
				Assert.AreEqual("us-east-1", aws.Region);
				Assert.AreEqual(4710, aws.Port);
				Assert.AreEqual(DiscoveryExecutionMode.THREAD, policy.discoveryExecutionMode);
				Assert.AreEqual(1000, policy.discoveryRefreshTimeoutMs);
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void AwsTagsWithoutAwsBlockRejected()
		{
			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: aws-tags
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				Assert.IsNull(ConfigTestHelpers.GetConfigProvider(client));
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void AwsTagsProviderBuildsAwsSeedProvider()
		{
			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: aws-tags
				      merge_policy: merge
				      refresh_interval_ms: 30000
				      tend_refresh_deadline_ms: 100
				      refresh_timeout_ms: 1000
				      aws:
				        region: us-east-1
				        filters:
				          - name: tag:aerospike-cluster
				            values:
				              - prod-a
				        address_field: private_ip
				        port: 3100
				        timeout_ms: 80
				        endpoint: http://127.0.0.1:59999
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
				Assert.IsInstanceOfType(policy.seedCandidateProvider, typeof(AwsEc2TagSeedCandidateProvider));
				AwsEc2TagSeedCandidateProvider aws = (AwsEc2TagSeedCandidateProvider)policy.seedCandidateProvider;
				Assert.AreEqual("us-east-1", aws.Region);
				Assert.AreEqual(3100, aws.Port);
				Assert.AreEqual(80, aws.Timeout);
				Assert.AreEqual(AwsEc2TagSeedCandidateProvider.AddressField.PRIVATE_IP, aws.Address);
				Assert.AreEqual("http://127.0.0.1:59999", aws.Endpoint);
				Assert.AreEqual(1, aws.Filters.Count);
				Assert.IsTrue(aws.Filters.ContainsKey("tag:aerospike-cluster"));
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void InvalidPortMapRejected()
		{
			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    translation:
				      provider: port-map
				      port_map:
				        "10.0.0.1:3000": "lb.example.com"
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				Assert.IsNull(ConfigTestHelpers.GetConfigProvider(client));
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void Version10RejectsDiscoveryBlock()
		{
			const string yaml = """
				version: 1.0.0
				static:
				  client:
				    discovery:
				      merge_policy: replace
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml);

			try
			{
				Assert.IsNull(ConfigTestHelpers.GetConfigProvider(client));
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void RegisteredProviderAndTranslator()
		{
			Dictionary<string, object> seenProviderOptions = null;
			Dictionary<string, object> seenTranslatorOptions = null;

			ClientPolicy code = OfflinePolicy();
			code.RegisterSeedCandidateProvider("recording", options =>
			{
				seenProviderOptions = new Dictionary<string, object>(options);
				return new StaticSeedCandidateProvider(new Host("10.0.0.5", 3000));
			});
			code.RegisterAddressTranslator("table", options =>
			{
				seenTranslatorOptions = new Dictionary<string, object>(options);
				return PassThroughAddressTranslator.Instance;
			});

			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: recording
				      region: us-west
				      refresh_interval_ms: 45000
				    translation:
				      provider: table
				      table_id: 7
				      on_miss: strict
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml, code);

			try
			{
				ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
				Assert.IsInstanceOfType(policy.seedCandidateProvider, typeof(StaticSeedCandidateProvider));
				Assert.AreSame(PassThroughAddressTranslator.Instance, policy.addressTranslator);
				Assert.AreEqual(45000, policy.discoveryRefreshIntervalMs);
				Assert.AreEqual(TranslationMissMode.STRICT, policy.translationOnMiss);
				Assert.IsNotNull(seenProviderOptions);
				Assert.AreEqual("us-west", seenProviderOptions["region"]);
				Assert.IsNotNull(seenTranslatorOptions);
				Assert.AreEqual(7, seenTranslatorOptions["table_id"]);
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void RegisteredPluginOptionsPreserveListsAndColonKeys()
		{
			Dictionary<string, object> seenProviderOptions = null;
			Dictionary<string, object> seenTranslatorOptions = null;

			ClientPolicy code = OfflinePolicy();
			code.RegisterSeedCandidateProvider("host-list", options =>
			{
				seenProviderOptions = new Dictionary<string, object>(options);
				return new StaticSeedCandidateProvider(new Host("10.0.0.5", 3000));
			});
			code.RegisterAddressTranslator("node-table", options =>
			{
				seenTranslatorOptions = new Dictionary<string, object>(options);
				return PassThroughAddressTranslator.Instance;
			});

			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: host-list
				      merge_policy: merge
				      enabled: true
				      hosts:
				        - "192.0.2.1:3000"
				        - "192.0.2.2:3000"
				    translation:
				      provider: node-table
				      on_miss: strict
				      table:
				        "10.0.0.1:3000": "lb.example.com:30001"
				        "BB9020011AC4202": "lb.example.com:30002"
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml, code);

			try
			{
				Assert.IsNotNull(seenProviderOptions);
				Assert.AreEqual(true, seenProviderOptions["enabled"]);
				Assert.IsInstanceOfType(seenProviderOptions["hosts"], typeof(List<object>));
				List<object> hosts = (List<object>)seenProviderOptions["hosts"];
				Assert.AreEqual(2, hosts.Count);
				Assert.AreEqual("192.0.2.1:3000", hosts[0]);
				Assert.AreEqual("192.0.2.2:3000", hosts[1]);

				Assert.IsNotNull(seenTranslatorOptions);
				Assert.IsInstanceOfType(seenTranslatorOptions["table"], typeof(Dictionary<string, object>));
				Dictionary<string, object> table =
					(Dictionary<string, object>)seenTranslatorOptions["table"];
				Assert.AreEqual("lb.example.com:30001", table["10.0.0.1:3000"]);
				Assert.AreEqual("lb.example.com:30002", table["BB9020011AC4202"]);
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void RegisterRejectsBuiltInNames()
		{
			ClientPolicy policy = new ClientPolicy();
			Assert.Throws<AerospikeException>(() =>
				policy.RegisterSeedCandidateProvider("dns", _ => new StaticSeedCandidateProvider()));
			Assert.Throws<AerospikeException>(() =>
				policy.RegisterAddressTranslator("port-map", _ => PassThroughAddressTranslator.Instance));
		}

		[TestMethod]
		public void OnMissOnlyKeepsCodeTranslator()
		{
			ClientPolicy code = OfflinePolicy();
			code.addressTranslator = PassThroughAddressTranslator.Instance;

			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    translation:
				      on_miss: strict
				dynamic:
				  client:
				    tend_interval: 1000
				""";

			(AerospikeClient client, string path) = Open(yaml, code);

			try
			{
				ClientPolicy policy = ConfigTestHelpers.GetClientPolicy(client);
				Assert.AreSame(PassThroughAddressTranslator.Instance, policy.addressTranslator);
				Assert.AreEqual(TranslationMissMode.STRICT, policy.translationOnMiss);
			}
			finally
			{
				Close(client, path);
			}
		}

		[TestMethod]
		public void RegisteredFactoriesRunOnceAndEveryInstanceIsClosed()
		{
			AssertRegisteredFactoriesRunOnce(register =>
			{
				ClientPolicy policy = OfflinePolicy();
				register(policy);
				return new AerospikeClient(policy, new Host("127.0.0.1", 1));
			});
		}

		[TestMethod]
		public void RegisteredFactoriesRunOnceAndEveryInstanceIsClosedAsync()
		{
			AssertRegisteredFactoriesRunOnce(register =>
			{
				AsyncClientPolicy policy = new AsyncClientPolicy
				{
					failIfNotConnected = false,
					timeout = 100
				};
				register(policy);
				return new AsyncClient(policy, new Host("127.0.0.1", 1));
			});
		}

		/// <summary>
		/// Construct a client whose YAML selects a registered provider and translator, then check
		/// that each factory ran once, the cluster uses that instance, and Close() closes it.
		/// </summary>
		private static void AssertRegisteredFactoriesRunOnce(Func<Action<ClientPolicy>, AerospikeClient> create)
		{
			List<ClosingSeedProvider> providers = new List<ClosingSeedProvider>();
			List<ClosingTranslator> translators = new List<ClosingTranslator>();

			const string yaml = """
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: counted-provider
				    translation:
				      provider: counted-translator
				""";

			string path = Path.Combine(Path.GetTempPath(), $"as-discovery-{Guid.NewGuid():N}.yaml");
			File.WriteAllText(path, yaml);
			Environment.SetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL", new Uri(path).AbsoluteUri);

			AerospikeClient client = create(policy =>
			{
				policy.RegisterSeedCandidateProvider("counted-provider", _ =>
				{
					ClosingSeedProvider provider = new ClosingSeedProvider();
					providers.Add(provider);
					return provider;
				});
				policy.RegisterAddressTranslator("counted-translator", _ =>
				{
					ClosingTranslator translator = new ClosingTranslator();
					translators.Add(translator);
					return translator;
				});
			});

			ISeedCandidateProvider clusterProvider = client.cluster.seedCandidateProvider;
			IAddressTranslator clusterTranslator = client.cluster.addressTranslator;

			// When the tend thread is running, it closes the provider and translator on exit, after
			// Close() returns. Wait for it before checking the close counts.
			Thread tend = (Thread)typeof(Cluster)
				.GetField("tendThread", BindingFlags.Instance | BindingFlags.NonPublic)
				.GetValue(client.cluster);
			Close(client, path);
			Assert.IsTrue(tend == null || tend.Join(TimeSpan.FromSeconds(10)), "tend thread did not exit");

			Assert.AreEqual(1, providers.Count, "seed candidate provider factory calls");
			Assert.AreEqual(1, translators.Count, "address translator factory calls");
			Assert.AreSame(providers[0], clusterProvider);
			Assert.AreSame(translators[0], clusterTranslator);
			Assert.AreEqual(1, providers[0].closeCount, "seed candidate provider Close calls");
			Assert.AreEqual(1, translators[0].closeCount, "address translator Close calls");
		}

		[TestMethod]
		public void ReloadReusesRegisteredPlugins()
		{
			AssertReloadReusesRegisteredPlugins(register =>
			{
				ClientPolicy policy = OfflinePolicy();
				register(policy);
				return new AerospikeClient(policy, new Host("127.0.0.1", 1));
			});
		}

		[TestMethod]
		public void ReloadReusesRegisteredPluginsAsync()
		{
			AssertReloadReusesRegisteredPlugins(register =>
			{
				AsyncClientPolicy policy = new AsyncClientPolicy
				{
					failIfNotConnected = false,
					timeout = 100
				};
				register(policy);
				return new AsyncClient(policy, new Host("127.0.0.1", 1));
			});
		}

		/// <summary>
		/// A reload must not run a registered factory again and must not re-validate the static
		/// discovery block: an invalid static edit must not block a dynamic change.
		/// </summary>
		private static void AssertReloadReusesRegisteredPlugins(Func<Action<ClientPolicy>, AerospikeClient> create)
		{
			List<ClosingSeedProvider> providers = new List<ClosingSeedProvider>();
			List<ClosingTranslator> translators = new List<ClosingTranslator>();

			static string Yaml(string discoveryProvider, int maxRetries) => $"""
				version: 1.2.0
				static:
				  client:
				    discovery:
				      provider: {discoveryProvider}
				    translation:
				      provider: counted-translator
				dynamic:
				  read:
				    max_retries: {maxRetries}
				""";

			string path = Path.Combine(Path.GetTempPath(), $"as-discovery-{Guid.NewGuid():N}.yaml");
			File.WriteAllText(path, Yaml("counted-provider", 7));
			Environment.SetEnvironmentVariable("AEROSPIKE_CLIENT_CONFIG_URL", new Uri(path).AbsoluteUri);

			AerospikeClient client = create(policy =>
			{
				policy.RegisterSeedCandidateProvider("counted-provider", _ =>
				{
					ClosingSeedProvider provider = new ClosingSeedProvider();
					providers.Add(provider);
					return provider;
				});
				policy.RegisterAddressTranslator("counted-translator", _ =>
				{
					ClosingTranslator translator = new ClosingTranslator();
					translators.Add(translator);
					return translator;
				});
			});

			try
			{
				Assert.AreEqual(7, ConfigTestHelpers.GetMergedReadPolicy(client).maxRetries);
				ISeedCandidateProvider clusterProvider = client.cluster.seedCandidateProvider;
				IAddressTranslator clusterTranslator = client.cluster.addressTranslator;

				// Dynamic edit only.
				File.WriteAllText(path, Yaml("counted-provider", 8));
				ConfigTestHelpers.TriggerConfigReload(client);
				Assert.AreEqual(8, ConfigTestHelpers.GetMergedReadPolicy(client).maxRetries);
				Assert.AreEqual(1, providers.Count, "seed candidate provider factory calls after reload");
				Assert.AreEqual(1, translators.Count, "address translator factory calls after reload");
				Assert.AreSame(clusterProvider, client.cluster.seedCandidateProvider);
				Assert.AreSame(clusterTranslator, client.cluster.addressTranslator);

				// Invalid static discovery edit plus a dynamic change: the dynamic change applies.
				File.WriteAllText(path, Yaml("dns", 9));
				ConfigTestHelpers.TriggerConfigReload(client);
				Assert.AreEqual(9, ConfigTestHelpers.GetMergedReadPolicy(client).maxRetries);
				Assert.AreEqual(1, providers.Count, "seed candidate provider factory calls after invalid static edit");
				Assert.AreSame(clusterProvider, client.cluster.seedCandidateProvider);
				Assert.AreEqual(0, providers[0].closeCount, "seed candidate provider closed by reload");
				Assert.AreEqual(0, translators[0].closeCount, "address translator closed by reload");
			}
			finally
			{
				Close(client, path);
			}

			Assert.AreEqual(1, providers[0].closeCount, "seed candidate provider Close calls");
			Assert.AreEqual(1, translators[0].closeCount, "address translator Close calls");
		}

		private sealed class ClosingSeedProvider : ISeedCandidateProvider
		{
			public int closeCount;

			public List<Host> RefreshSeedCandidates(SeedCandidateContext ctx) =>
				new List<Host> { new Host("127.0.0.1", 1) };

			public bool NeedsPeriodicRefresh() => false;

			public bool SupportsDeadline() => true;

			public void Close() => closeCount++;
		}

		private sealed class ClosingTranslator : IAddressTranslator
		{
			public int closeCount;

			public Host Translate(Endpoint advertised) => null;

			public void Close() => closeCount++;
		}
	}
}
