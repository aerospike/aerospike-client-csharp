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

namespace Aerospike.Client
{
	/// <summary>
	/// Latency buckets for a command group (See <see cref="Latency.LatencyType"/>).
	/// Latency bucket counts are cumulative and not reset on each metrics snapshot interval.
	/// </summary>
	public sealed class LatencyBuckets
	{
		private volatile long[] buckets;
		private readonly int latencyShift;
		private readonly MetricsLatencyUnit latencyUnit;
		private readonly long nanosecondsPerUnit;
		private long sum;
		private long min = long.MaxValue;
		private long max;

		/// <summary>
		/// Initialize latency buckets.
		/// </summary>
		/// <param name="latencyColumns">number of latency buckets</param>
		/// <param name="latencyShift">power of 2 multiple between each range bucket in latency histograms starting at bucket 3.
		/// 							The first 2 buckets are &lt;=1ms and &gt;1ms.</param>
		public LatencyBuckets(int latencyColumns, int latencyShift)
			: this(
				latencyColumns,
				latencyShift,
				MetricsLatencyUnit.Milliseconds)
		{
		}

		internal LatencyBuckets(
			int latencyColumns,
			int latencyShift,
			MetricsLatencyUnit latencyUnit)
		{
			this.latencyShift = latencyShift;
			this.latencyUnit = latencyUnit;
			nanosecondsPerUnit = latencyUnit == MetricsLatencyUnit.Microseconds
				? 1_000
				: 1_000_000;
			buckets = new long[latencyColumns];
		}

		/// <summary>
		/// Return number of buckets.
		/// </summary>
		public int GetMax()
		{
			return buckets.Length;
		}

		/// <summary>
		/// Return cumulative count of a bucket.
		/// </summary>
		public long GetBucket(int i)
		{
			return Volatile.Read(ref buckets[i]);
		}

		/// <summary>
		/// Increment count of bucket corresponding to the elapsed time in milliseconds.
		/// The time is converted to the unit of the buckets and truncated to a whole unit.
		/// </summary>
		public void Add(double elapsed)
		{
			double value = latencyUnit == MetricsLatencyUnit.Microseconds
				? elapsed * 1_000
				: elapsed;
			Record(value >= long.MaxValue ? long.MaxValue : value > 0 ? (long)value : 0);
		}

		internal void AddNanoseconds(long elapsedNanoseconds)
		{
			Record(elapsedNanoseconds / nanosecondsPerUnit);
		}

		/// <summary>
		/// Add one sample, in the unit of the buckets. The sum, minimum and maximum come first,
		/// so a reader that sees the bucket count also sees them.
		/// </summary>
		private void Record(long value)
		{
			Interlocked.Add(ref sum, value);
			LowerMin(value);
			RaiseMax(value);
			Interlocked.Increment(ref buckets[GetIndex(value)]);
		}

		private void LowerMin(long value)
		{
			long current = Volatile.Read(ref min);

			while (value < current)
			{
				long seen = Interlocked.CompareExchange(ref min, value, current);

				if (seen == current)
				{
					return;
				}
				current = seen;
			}
		}

		private void RaiseMax(long value)
		{
			long current = Volatile.Read(ref max);

			while (value > current)
			{
				long seen = Interlocked.CompareExchange(ref max, value, current);

				if (seen == current)
				{
					return;
				}
				current = seen;
			}
		}

		internal bool Matches(MetricsHistogramShape shape)
		{
			return buckets.Length == shape.Columns &&
				latencyShift == shape.Shift &&
				latencyUnit == shape.Unit;
		}

		internal long[] CopyBuckets()
		{
			long[] current = buckets;
			long[] copy = new long[current.Length];

			for (int i = 0; i < copy.Length; i++)
			{
				copy[i] = Volatile.Read(ref current[i]);
			}
			return copy;
		}

		/// <summary>
		/// Copy the buckets and the summary. The buckets are read first, so the sum, minimum and
		/// maximum include every sample in the buckets.
		/// </summary>
		internal LatencyHistogramSnapshot Read()
		{
			long[] copy = CopyBuckets();
			return new LatencyHistogramSnapshot(
				copy,
				Volatile.Read(ref sum),
				Volatile.Read(ref min),
				Volatile.Read(ref max));
		}

		internal bool HasSamples
		{
			get
			{
				long[] current = buckets;

				for (int i = 0; i < current.Length; i++)
				{
					if (Volatile.Read(ref current[i]) != 0)
					{
						return true;
					}
				}
				return false;
			}
		}

		/// <summary>
		/// Add the samples of another histogram of the same shape: the buckets and the sum, and
		/// the smaller minimum and the larger maximum.
		/// </summary>
		internal void AddFrom(LatencyBuckets source)
		{
			long[] copy = source.CopyBuckets();
			long sourceSum = Volatile.Read(ref source.sum);
			long sourceMin = Volatile.Read(ref source.min);
			long sourceMax = Volatile.Read(ref source.max);

			Interlocked.Add(ref sum, sourceSum);
			LowerMin(sourceMin);
			RaiseMax(sourceMax);
			AddBuckets(copy);
		}

		internal void AddBuckets(IReadOnlyList<long> source)
		{
			int count = Math.Min(buckets.Length, source.Count);

			for (int i = 0; i < count; i++)
			{
				Interlocked.Add(ref buckets[i], source[i]);
			}
		}

		private int GetIndex(long elapsed)
		{
			int lastBucket = buckets.Length - 1;
			long limit = 1;

			for (int i = 0; i < lastBucket; i++)
			{
				if (elapsed <= limit)
				{
					return i;
				}
				// A shift of 64 or more, or a limit that would overflow, must not wrap to a smaller limit.
				limit = latencyShift >= 63 || limit > (long.MaxValue >> latencyShift)
					? long.MaxValue
					: limit << latencyShift;
			}
			return lastBucket;
		}
	}
}
