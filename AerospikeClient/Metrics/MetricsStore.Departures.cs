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

namespace Aerospike.Client
{
	internal sealed partial class MetricsStore
	{
		/// <summary>
		/// Retire the object of a node name and keep a copy of its final values in the departed
		/// map. A write that reaches the retired object later is ignored. The copy seeds a node
		/// of the same name that joins later. It is exported once, then it stays as a seed until
		/// the map needs the space.
		/// </summary>
		internal void RetireNode(
			string name,
			string address,
			int port,
			int errorRate,
			MetricsNodeFile file)
		{
			name ??= string.Empty;

			lock (createLock)
			{
				if (!nodes.TryGetValue(name, out NodeMetrics entry))
				{
					return;
				}

				MetricsRuntimeConfig current = config;
				NodeMetrics final = entry.RetireAndCopy(name, current.Shape);

				if (final == null)
				{
					return;
				}
				nodes.TryRemove(name, out _);

				lock (departedLock)
				{
					if (departed.Count >= MaximumDepartureNames)
					{
						DepartedEntry reusable = departed.Values
							.Where(candidate => !candidate.Pending)
							.OrderBy(candidate => candidate.Revision)
							.FirstOrDefault();

						if (reusable == null)
						{
							departureTruncationGeneration++;
							return;
						}
						departed.Remove(reusable.Name);
					}

					departed[name] = new DepartedEntry(name)
					{
						Final = final,
						Address = address ?? string.Empty,
						Port = port,
						ErrorRate = errorRate,
						File = file,
						Revision = ++departureRevision,
						Pending = true
					};
				}
			}
		}

		internal MetricsDepartureCapture CaptureDepartures(
			MetricsRuntimeConfig expected)
		{
			if (expected == null)
			{
				return MetricsDepartureCapture.Empty;
			}

			lock (departedLock)
			{
				List<MetricsDepartedNodeCapture> pending = new();
				List<(string Name, long Revision)> revisions = new();

				foreach (DepartedEntry entry in departed.Values
					.Where(entry => entry.Pending)
					.OrderBy(entry => entry.Name, StringComparer.Ordinal))
				{
					pending.Add(new MetricsDepartedNodeCapture(
						entry.Name,
						entry.Address,
						entry.Port,
						entry.ErrorRate,
						entry.Final.Read(entry.Name, expected.Shape),
						entry.File));
					revisions.Add((entry.Name, entry.Revision));
				}

				return new MetricsDepartureCapture(
					pending,
					departureTruncationGeneration != 0,
					new MetricsDepartureToken(
						this,
						revisions,
						departureTruncationGeneration));
			}
		}

		/// <summary>
		/// Mark the entries of a good export as exported. An entry that was retired again
		/// since the capture has a newer revision and stays pending.
		/// </summary>
		internal void AcknowledgeDepartures(MetricsDepartureToken token)
		{
			if (token == null || !ReferenceEquals(token.Store, this))
			{
				return;
			}

			lock (departedLock)
			{
				foreach ((string name, long revision) in token.Revisions)
				{
					if (departed.TryGetValue(name, out DepartedEntry entry) &&
						entry.Revision == revision)
					{
						entry.Pending = false;
					}
				}

				if (token.TruncationGeneration != 0 &&
					token.TruncationGeneration ==
						departureTruncationGeneration)
				{
					departureTruncationGeneration = 0;
				}
			}
		}
	}
}
