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
using Aerospike.Client.Config;
using System.Reflection;

namespace Aerospike.Test
{
	[TestClass]
	public class TestConfigurationDataHelpers
	{
		[TestMethod]
		public void HasMetricsWhenEnableSet()
		{
			ConfigurationDatav1_0_0 data = new();
			data.dynamicConfig.metrics.enable = true;
			Assert.IsTrue(data.HasMetrics());
		}

		[TestMethod]
		public void HasMetricsWhenEnabledSet()
		{
			ConfigurationDatav1_2_0 data = new();
			data.dynamicConfig.metrics.enabled = true;

			Assert.IsTrue(data.HasMetrics());
			Assert.IsTrue(data.GetMetricsEnabled().Value);
			Assert.IsFalse(data.HasLegacyMetricsEnable());
		}

		[TestMethod]
		public void LegacyMetricsEnableIsIdentified()
		{
			ConfigurationDatav1_0_0 data = new();
			data.dynamicConfig.metrics.enable = false;

			Assert.IsFalse(data.GetMetricsEnabled().Value);
			Assert.IsTrue(data.HasLegacyMetricsEnable());
		}

		[TestMethod]
		public void HasMetricsFalseWhenEnableUnset()
		{
			ConfigurationDatav1_0_0 data = new();
			data.dynamicConfig.metrics.latency_shift = 1;
			Assert.IsFalse(data.HasMetrics());
		}

		[TestMethod]
		public void HasMetricsFalseWhenConfigNull()
		{
			IConfigurationData data = null;
			Assert.IsFalse(data.HasMetrics());
		}

		[TestMethod]
		public void MetricsSectionDetectionCountsAnyKeyAndIgnoresNestedDefaults()
		{
			Assert.IsFalse(new ConfigurationDatav1_2_0().HasMetricsSection());

			ConfigurationDatav1_2_0 emptyLabels = new();
			emptyLabels.dynamicConfig.metrics.labels = new Dictionary<string, string>();
			Assert.IsFalse(emptyLabels.HasMetricsSection());

			IConfigurationData nullData = null;
			Assert.IsFalse(nullData.HasMetricsSection());

			foreach (PropertyInfo[] path in LeafPaths(typeof(MetricsConfig)))
			{
				ConfigurationDatav1_2_0 data = new();
				SetLeaf(data.dynamicConfig.metrics, path, 0);
				Assert.IsTrue(
					data.HasMetricsSection(),
					$"Expected metrics section for {string.Join(".", path.Select(item => item.Name))}.");
			}
		}

		[TestMethod]
		public void HasMetricsKeepsReleasedMeaningForSectionWithoutSwitch()
		{
			ConfigurationDatav1_2_0 data = new();
			data.dynamicConfig.metrics.latency_shift = 1;
			Assert.IsFalse(data.HasMetrics());

			data.dynamicConfig.metrics.enable = true;
			Assert.IsTrue(data.HasMetrics());

			data.dynamicConfig.metrics.enable = null;
			data.dynamicConfig.metrics.enabled = true;
			Assert.IsTrue(data.HasMetrics());
		}

		[TestMethod]
		public void HasDBWCsendKeyWhenSet()
		{
			ConfigurationDatav1_0_0 data = new();
			data.dynamicConfig.batch_write.send_key = true;
			Assert.IsTrue(data.HasDBWCsendKey());
		}

		[TestMethod]
		public void HasDBUDFCsendKeyWhenSet()
		{
			ConfigurationDatav1_0_0 data = new();
			data.dynamicConfig.batch_udf.send_key = true;
			Assert.IsTrue(data.HasDBUDFCsendKey());
		}

		[TestMethod]
		public void HasDBDCsendKeyWhenSet()
		{
			ConfigurationDatav1_0_0 data = new();
			data.dynamicConfig.batch_delete.send_key = true;
			Assert.IsTrue(data.HasDBDCsendKey());
		}

		[TestMethod]
		public void HasSendKeyHelpersFalseWhenUnset()
		{
			ConfigurationDatav1_0_0 data = new();
			Assert.IsFalse(data.HasDBWCsendKey());
			Assert.IsFalse(data.HasDBUDFCsendKey());
			Assert.IsFalse(data.HasDBDCsendKey());
		}

		private static IEnumerable<PropertyInfo[]> LeafPaths(Type type)
		{
			foreach (PropertyInfo property in type.GetProperties(BindingFlags.Instance | BindingFlags.Public))
			{
				Type valueType = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;

				if (valueType.Namespace == typeof(MetricsConfig).Namespace &&
					valueType.IsClass &&
					valueType != typeof(string))
				{
					foreach (PropertyInfo[] child in LeafPaths(valueType))
					{
						yield return new[] { property }.Concat(child).ToArray();
					}
				}
				else
				{
					yield return new[] { property };
				}
			}
		}

		private static void SetLeaf(object target, PropertyInfo[] path, int index)
		{
			PropertyInfo property = path[index];

			if (index + 1 < path.Length)
			{
				object child = property.GetValue(target);
				SetLeaf(child, path, index + 1);
				return;
			}

			Type valueType = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;
			object value =
				valueType == typeof(bool) ? true :
				valueType == typeof(int) ? 1 :
				valueType == typeof(ulong) ? (ulong)1 :
				valueType == typeof(string) ? "" :
				valueType == typeof(Dictionary<string, string>)
					? new Dictionary<string, string> { ["region"] = "test" } :
					throw new InvalidOperationException($"Unsupported metrics property type {valueType}.");
			property.SetValue(target, value);
		}
	}
}
