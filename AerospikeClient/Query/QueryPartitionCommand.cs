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
	public sealed class QueryPartitionCommand : MultiCommand
	{
		private readonly Statement statement;
		private readonly ulong taskId;
		private readonly RecordSet recordSet;
		private readonly ReduceSpec<Record, Record> reducer;
		private readonly PartitionTracker tracker;
		private readonly NodePartitions nodePartitions;
		private readonly bool sendTopK;

		public QueryPartitionCommand
		(
			Cluster cluster,
			Policy policy,
			Statement statement,
			ulong taskId,
			RecordSet recordSet,
			PartitionTracker tracker,
			NodePartitions nodePartitions
		) : this(cluster, policy, statement, taskId, recordSet, null, tracker, nodePartitions, false)
		{
		}

		internal QueryPartitionCommand
		(
			Cluster cluster,
			Policy policy,
			Statement statement,
			ulong taskId,
			RecordSet recordSet,
			ReduceSpec<Record, Record> reducer,
			PartitionTracker tracker,
			NodePartitions nodePartitions,
			bool sendTopK
		) : base(cluster, policy, nodePartitions.node, statement.ns, tracker.socketTimeout, tracker.totalTimeout)
		{
			this.statement = statement;
			this.taskId = taskId;
			this.recordSet = recordSet;
			this.reducer = reducer;
			this.tracker = tracker;
			this.nodePartitions = nodePartitions;
			this.sendTopK = sendTopK;
		}

		public override void Execute()
		{
			// Bound response reads by the tracker's totalTimeout deadline.
			deadline = tracker.Deadline;

			try
			{
				ExecuteCommand();
			}
			catch (AerospikeException ae)
			{
				// Pass commandSentCounter so Top-K can refuse retry after a reply was
				// cut off (timeout or connection close) without blocking pre-send retries.
				if (!tracker.ShouldRetry(nodePartitions, ae, commandSentCounter))
				{
					throw;
				}
			}
		}

		protected override Latency.LatencyType GetLatencyType()
		{
			return Latency.LatencyType.QUERY;
		}

		protected internal override void WriteBuffer()
		{
			SetQuery(cluster, policy, statement, taskId, false, nodePartitions, nodePartitions.node, sendTopK);
		}

		protected internal override bool ParseRow()
		{
			ulong bval;
			Key key = ParseKey(fieldCount, out bval);

			if ((info3 & Command.INFO3_PARTITION_DONE) != 0)
			{
				// When an error code is received, mark partition as unavailable
				// for the current round. Unavailable partitions will be retried
				// in the next round. Generation is overloaded as partitionId.
				// Top-K must not retry TIMEOUT via that path.
				if (resultCode != 0)
				{
					if (statement.HasTopK && resultCode == ResultCode.TIMEOUT)
					{
						throw CreateException(resultCode);
					}
					tracker.PartitionUnavailable(nodePartitions, generation);
				}
				return true;
			}

			if (resultCode != 0)
			{
				throw CreateException(resultCode);
			}

			Record record = ParseRecord();

			if (!valid)
			{
				throw new AerospikeException.QueryTerminated();
			}

			if (tracker.AllowRecord())
			{
				if (reducer != null)
				{
					// Feed the client-side global reduce combiner instead of streaming this
					// partial result directly to the caller. The executor emits the merged
					// result (if any) once all partitions have been received.
					reducer.AcceptPartial(record, key, lastUpdateTime);

					if (sendTopK)
					{
						// The server streams Top-K in rank order, not digest order, so
						// resuming after this digest would skip ranked candidates not yet
						// streamed. The merge drops the duplicates a full re-query returns.
						tracker.CountRecord(nodePartitions);
					}
					else
					{
						tracker.SetLast(nodePartitions, key, bval);
					}
				}
				else if (!recordSet.Put(new KeyRecord(key, record)))
				{
					Stop();
					throw new AerospikeException.QueryTerminated();
				}
				else
				{
					tracker.SetLast(nodePartitions, key, bval);
				}
			}
			return true;
		}
	}
}
