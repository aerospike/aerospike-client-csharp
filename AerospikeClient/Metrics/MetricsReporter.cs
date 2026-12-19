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
	/// <summary>
	/// The timer thread of the exporters. One cycle runs every interval, measured from the end of
	/// the previous cycle, so missed ticks coalesce into one export. The thread holds no store:
	/// the cycle action reads what it needs from the manager.
	/// </summary>
	internal sealed class MetricsReporter
	{
		private readonly object sync = new();
		private readonly AutoResetEvent wake = new(false);
		private readonly Action exportCycle;
		private readonly IMetricsClock clock;
		private readonly Thread thread;
		private TimeSpan interval;
		private long intervalGeneration;
		private bool started;
		private bool stopping;

		internal MetricsReporter(
			TimeSpan interval,
			Action exportCycle,
			IMetricsClock clock = null)
		{
			this.interval = interval;
			this.exportCycle = exportCycle;
			this.clock = clock ?? SystemMetricsClock.Instance;
			thread = new Thread(Run)
			{
				IsBackground = true,
				Name = "metrics-reporter"
			};
		}

		internal void Start()
		{
			thread.Start();
			started = true;
		}

		/// <summary>
		/// A changed interval restarts the wait of the running thread.
		/// </summary>
		internal void SetInterval(TimeSpan replacement)
		{
			lock (sync)
			{
				if (stopping)
				{
					return;
				}

				if (interval != replacement)
				{
					interval = replacement;
					intervalGeneration++;
				}
				wake.Set();
			}
		}

		/// <summary>
		/// Stop the thread and wait for the cycle in flight. A reporter that never started only
		/// releases its event.
		/// </summary>
		internal void Stop()
		{
			lock (sync)
			{
				if (stopping)
				{
					return;
				}
				stopping = true;
			}
			wake.Set();

			if (started)
			{
				thread.Join();
			}
			wake.Dispose();
		}

		private void Run()
		{
			long observedGeneration = -1;
			long periodStart = 0;

			while (true)
			{
				TimeSpan current;

				lock (sync)
				{
					if (stopping)
					{
						return;
					}
					current = interval;

					if (observedGeneration != intervalGeneration)
					{
						observedGeneration = intervalGeneration;
						periodStart = clock.GetTimestamp();
					}
				}

				long intervalNanoseconds = ToNanoseconds(current);
				long elapsed = clock.GetElapsedNanoseconds(periodStart);

				if (elapsed < intervalNanoseconds)
				{
					clock.Wait(wake, GetWaitMilliseconds(intervalNanoseconds - elapsed));
					continue;
				}

				try
				{
					exportCycle();
				}
				catch (Exception e)
				{
					Log.Warn("Metrics reporter snapshot failed: " + Util.GetErrorMessage(e));
				}

				lock (sync)
				{
					observedGeneration = intervalGeneration;
					periodStart = clock.GetTimestamp();
				}
			}
		}

		private static long ToNanoseconds(TimeSpan span)
		{
			double nanoseconds = span.TotalMilliseconds * 1_000_000d;
			return nanoseconds >= long.MaxValue ? long.MaxValue : (long)Math.Ceiling(nanoseconds);
		}

		private static int GetWaitMilliseconds(long nanoseconds)
		{
			double milliseconds = nanoseconds / 1_000_000d;
			return milliseconds >= int.MaxValue
				? int.MaxValue
				: Math.Max(1, (int)Math.Ceiling(milliseconds));
		}
	}
}
