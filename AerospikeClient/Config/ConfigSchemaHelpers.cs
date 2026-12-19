/* 
 * Copyright 2012-2025 Aerospike, Inc.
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
using System.Collections;
using System.Reflection;

namespace Aerospike.Client.Config
{
	public static class ConfigurationDataHelpers
	{
		public static bool HasMetrics(this IConfigurationData configData)
		{
			return configData != null && configData.dynamicConfig != null &&
				configData.dynamicConfig.metrics != null &&
				(configData.dynamicConfig.metrics.enable.HasValue ||
				configData.dynamicConfig.metrics.enabled.HasValue);
		}

		public static bool? GetMetricsEnabled(this IConfigurationData configData)
		{
			MetricsConfig metrics = configData?.dynamicConfig?.metrics;

			if (metrics == null)
			{
				return null;
			}
			return metrics.enabled ?? metrics.enable;
		}

		public static bool HasLegacyMetricsEnable(this IConfigurationData configData)
		{
			return configData?.dynamicConfig?.metrics?.enable.HasValue == true;
		}

		internal static bool HasMetricsSection(this IConfigurationData configData)
		{
			MetricsConfig metrics = configData?.dynamicConfig?.metrics;
			return metrics != null && AnyKeySet(metrics);
		}

		internal static bool MetricsOwnedByFile(this IConfigurationData configData)
		{
			return configData.HasMetricsSection() &&
				!configData.HasLegacyMetricsEnable();
		}

		internal static bool? GetMetricsFileState(this IConfigurationData configData)
		{
			return configData.HasMetricsSection()
				? configData.GetMetricsEnabled() ?? false
				: null;
		}

		private static bool AnyKeySet(object target)
		{
			foreach (PropertyInfo property in target.GetType()
				.GetProperties(BindingFlags.Instance | BindingFlags.Public))
			{
				object value = property.GetValue(target);

				if (value == null)
				{
					continue;
				}

				if (value is string)
				{
					return true;
				}

				if (value is IDictionary dictionary)
				{
					if (dictionary.Count > 0)
					{
						return true;
					}
					continue;
				}

				Type valueType = value.GetType();

				if (valueType.IsClass &&
					valueType.Namespace == typeof(MetricsConfig).Namespace)
				{
					if (AnyKeySet(value))
					{
						return true;
					}
					continue;
				}
				return true;
			}
			return false;
		}

		public static bool HasDBWCsendKey(this IConfigurationData configData)
		{
			return configData != null && configData.dynamicConfig != null &&
				configData.dynamicConfig.batch_write != null &&
				configData.dynamicConfig.batch_write.send_key != null;
		}

		public static bool HasDBUDFCsendKey(this IConfigurationData configData)
		{
			return configData != null && configData.dynamicConfig != null &&
				configData.dynamicConfig.batch_udf != null &&
				configData.dynamicConfig.batch_udf.send_key != null;
		}

		public static bool HasDBDCsendKey(this IConfigurationData configData)
		{
			return configData != null && configData.dynamicConfig != null &&
				configData.dynamicConfig.batch_delete != null &&
				configData.dynamicConfig.batch_delete.send_key != null;
		}


	}
}
