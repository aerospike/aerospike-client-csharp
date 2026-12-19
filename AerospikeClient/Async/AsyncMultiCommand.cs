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
	public abstract class AsyncMultiCommand : AsyncCommand
	{
		protected internal readonly AsyncNode serverNode;
		protected internal int info3;
		protected internal int batchIndex;
		protected internal readonly bool isOperation;
		protected internal volatile bool valid = true;

		/// <summary>
		/// Batch constructor.
		/// </summary>
		public AsyncMultiCommand(AsyncCluster cluster, Policy policy, AsyncNode node, bool isOperation)
			: this(cluster, policy, node, null, isOperation)
		{
		}

		/// <summary>
		/// Batch constructor with the batch namespace.
		/// </summary>
		public AsyncMultiCommand(AsyncCluster cluster, Policy policy, AsyncNode node, string ns, bool isOperation)
			: base(cluster, policy, ns)
		{
			this.serverNode = node;
			this.isOperation = isOperation;
		}

		/// <summary>
		/// Scan/Query constructor.
		/// </summary>
		public AsyncMultiCommand(AsyncCluster cluster, Policy policy, AsyncNode node, int socketTimeout, int totalTimeout, string ns)
			: base(cluster, policy, socketTimeout, totalTimeout, ns)
		{
			this.serverNode = node;
			this.isOperation = false;
		}

		public AsyncMultiCommand(AsyncMultiCommand other) : base(other)
		{
			this.serverNode = other.serverNode;
			this.isOperation = other.isOperation;
		}

		protected internal sealed override void ParseCommand()
		{
			if (!valid)
			{
				throw new AerospikeException.QueryTerminated();
			}

			if (ParseGroup())
			{
				Finish();
				return;
			}

			// Prepare for next group.
			ReceiveNext();
		}

		protected internal override Node GetNode(Cluster cluster)
		{
			return serverNode;
		}

		protected internal override bool PrepareRetry(bool timeout)
		{
			return true;
		}

		private bool ParseGroup()
		{
			BatchRowBytes rows = RowBytes;

			// Parse each message response and add it to the result array
			while (dataOffset < dataLength)
			{
				int rowStart = dataOffset;
				dataOffset += 3;
				info3 = dataBuffer[dataOffset];
				dataOffset += 2;
				resultCode = dataBuffer[dataOffset];

				// If this is the end marker of the response, do not proceed further.
				if ((info3 & Command.INFO3_LAST) != 0)
				{
					if (resultCode != 0)
					{
						// Query/scan start failures carry field 45 in this end marker.
						// Parse it before throwing, but never let malformed detail hide
						// the original server result code.
						try
						{
							int count = ByteUtil.BytesToShort(dataBuffer, dataOffset + 13);
							dataOffset += 17;
							SkipKey(count);
						}
						catch
						{
							ResetServerErrorDetail();
						}
						throw CreateException(resultCode);
					}
					return true;
				}

				dataOffset++;
				generation = ByteUtil.BytesToInt(dataBuffer, dataOffset);
				dataOffset += 4;
				expiration = ByteUtil.BytesToInt(dataBuffer, dataOffset);
				dataOffset += 4;
				batchIndex = ByteUtil.BytesToInt(dataBuffer, dataOffset);
				dataOffset += 4;
				fieldCount = ByteUtil.BytesToShort(dataBuffer, dataOffset);
				dataOffset += 2;
				opCount = ByteUtil.BytesToShort(dataBuffer, dataOffset);
				dataOffset += 2;

				ParseRow();
				rows?.EndInRow(dataOffset - rowStart);
			}
			return false;
		}

		protected internal abstract void ParseRow();

		protected internal Record ParseRecord()
		{
			if (opCount <= 0)
			{
				return new Record(null, generation, expiration);
			}

			return policy.recordParser.ParseRecord(dataBuffer, ref dataOffset, opCount, generation, expiration, isOperation);
		}

		protected internal void Stop()
		{
			valid = false;
		}
	}
}
