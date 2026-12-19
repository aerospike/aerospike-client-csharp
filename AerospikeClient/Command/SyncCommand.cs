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
using System.Net.Sockets;
using static Aerospike.Client.Latency;

namespace Aerospike.Client
{
	public abstract class SyncCommand : Command
	{
		protected readonly Cluster cluster;
		protected readonly Policy policy;
		internal int iteration = 1;
		internal int commandSentCounter;
		internal DateTime deadline;
		internal string ns;
		private MetricsCall metricsCall;
		private LatencyType metricsLatencyType = LatencyType.NONE;
		private MetricsAttempt commandMetricsAttempt;
		private bool commandMetricsStarted;
		private bool commandMetricsClientTimeout;
		private Node subBatchNode;
		private long subBatchStart;
		private bool queryServerMetrics;
		private MetricsCall queryMetrics;
		private readonly CommandOrigin origin;
		private IReadOnlyList<string> metricsNamespaces;

		/// <summary>
		/// Default constructor.
		/// </summary>
		public SyncCommand(Cluster cluster, Policy policy, string ns)
			: this(cluster, policy, ns, CommandOrigin.UserCall)
		{
		}

		private protected SyncCommand(
			Cluster cluster,
			Policy policy,
			string ns,
			CommandOrigin origin)
			: base(policy.socketTimeout, policy.totalTimeout, policy.maxRetries)
		{
			this.cluster = cluster;
			this.policy = policy;
			this.deadline = DateTime.MinValue;
			this.ns = ns;
			this.origin = origin;
			metricsCall = cluster.CaptureMetricsCall();
			this.vectorSupported = cluster.hasVector;
		}

		/// <summary>
		/// Scan/Query constructor.
		/// </summary>
		public SyncCommand(Cluster cluster, Policy policy, int socketTimeout, int totalTimeout, string ns)
			: base(socketTimeout, totalTimeout, 0)
		{
			this.cluster = cluster;
			this.policy = policy;
			this.deadline = DateTime.MinValue;
			this.ns = ns;
			this.origin = CommandOrigin.UserCall;
			metricsCall = cluster.CaptureMetricsCall();
			this.vectorSupported = cluster.hasVector;
		}

		internal void SetMetricsCall(MetricsCall call)
		{
			metricsCall = call;
		}

		public virtual void Execute()
		{
			if (totalTimeout > 0)
			{
				deadline = DateTime.UtcNow.AddMilliseconds(totalTimeout);
			}
			ExecuteCommand();
		}

		public void ExecuteCommand()
		{
			StartCommandMetrics();

			try
			{
				ExecuteCommandCore();
				metricsCall?.MarkSuccessfulWork();
			}
			catch (AerospikeException)
			{
				metricsCall?.CompleteFailure();
				throw;
			}
			catch (Exception)
			{
				metricsCall?.CompleteFailure();
				throw;
			}
			finally
			{
				CompleteQueryServerMetrics();
			}
		}

		private void ExecuteCommandCore()
		{
			Node node;
			AerospikeException exception = null;
			bool metricsEnabled = cluster.MetricsOperationalEnabled;
			LatencyType latencyType = metricsEnabled ? GetLatencyType() : LatencyType.NONE;
			bool isClientTimeout;
			bool staleRetry = false;
			long attemptBytesOut;
			long staleBytesOut = 0;

			// Execute command until successful, timed out or maximum iterations have been reached.
			while (true)
			{
				commandMetricsClientTimeout = false;
				commandMetricsAttempt = null;
				attemptBytesOut = 0;

				try
				{
					node = GetNode();
					commandMetricsAttempt = metricsLatencyType == LatencyType.NONE
						? null
						: BeginCommandAttempt(node);

					if (staleBytesOut > 0)
					{
						// A stale-connection retry is not a new attempt. Keep the bytes of the dropped send.
						commandMetricsAttempt?.AddBytes(0, staleBytesOut);
						staleBytesOut = 0;
					}
				}
				catch (AerospikeException ae)
				{
					ae.Policy = policy;
					ae.Iteration = iteration;
					ae.SetInDoubt(IsWrite(), commandSentCounter);
					throw;
				}

				try
				{
					node.ValidateErrorCount();
					Connection conn = staleRetry ?
						node.GetNewConnection(socketTimeout, policy.TimeoutDelay) :
						node.GetConnection(socketTimeout, policy.TimeoutDelay);
					int sentCounter = commandSentCounter;

					try
					{
						// Set command buffer.
						WriteBuffer();

						// Send command.
						conn.Write(dataBuffer, dataOffset);
						commandSentCounter++;

						commandMetricsAttempt?.AddBytes(0, dataOffset);
						attemptBytesOut = dataOffset;

						// Parse results.
						ParseResult(node, conn);
						RecordResultMetrics(node);

						// Put connection back in pool.
						node.PutConnection(conn);

						commandMetricsAttempt?.TrySucceed(node);

						// Command has completed successfully.  Exit method.
						return;
					}
					catch (AerospikeException ae)
					{
						if (ae.KeepConnection())
						{
							// Put connection back in pool.
							node.PutConnection(conn);
						}
						else
						{
							// Close socket to flush out possible garbage.  Do not put back in pool.
							node.CloseConnectionOnError(conn);
						}

						if (ae.Result == ResultCode.TIMEOUT)
						{
							// Retry on server timeout.
							exception = new AerospikeException.Timeout(policy, false);
							isClientTimeout = false;
							commandMetricsClientTimeout = false;
							node.IncrErrorRate();
							node.AddTimeout(ns);
						}
						else if (ae.Result == ResultCode.DEVICE_OVERLOAD)
						{
							// Add to circuit breaker error count and retry.
							exception = ae;
							isClientTimeout = false;
							commandMetricsClientTimeout = false;
							node.IncrErrorRate();
							node.AddError(ns);
						}
						else if (ae.Result == ResultCode.KEY_BUSY)
						{
							exception = ae;
							isClientTimeout = false;
							commandMetricsClientTimeout = false;
							node.IncrErrorRate();
							node.AddKeyBusy(ns);
						}
						else
						{
							// The outer catch adds the node error count. Count it once.
							commandMetricsAttempt?.TryFail(node, ae, false);
							throw;
						}
					}
					catch (Connection.ReadTimeout crt)
					{
						if (policy.TimeoutDelay > 0)
						{
							cluster.RecoverConnection(new ConnectionRecover(conn, node, policy.TimeoutDelay, crt, IsSingle()));
							conn = null;
						}
						else
						{
							cluster.MetricsStore?.AddImmediateTimeout();
							// Match Java closeConnection: count toward maxErrorRate (CloseConnection alone does not).
							node.CloseConnectionOnError(conn);
						}
						exception = new AerospikeException.Timeout(policy, true);
						isClientTimeout = true;
						commandMetricsClientTimeout = true;
						node.AddTimeout(ns);
					}
					catch (SocketException se)
					{
						if (!staleRetry && IsStaleConnection(se, commandSentCounter != sentCounter) &&
							node.CloseStaleConnection(conn))
						{
							// Pooled socket was already closed by the peer. Same attempt on a new connection.
							staleRetry = true;
							staleBytesOut += attemptBytesOut;
							continue;
						}

						// TLS 1.3 can reject a client cert with an alert on the first read of a new
						// connection after the handshake already succeeded. That send never reached
						// the server — do not count it toward in-doubt.
						if (conn.IsTlsFirstReadConnectionFailure(se))
						{
							commandSentCounter = sentCounter;
						}

						// Socket errors are considered temporary anomalies.
						// Retry after closing connection.
						node.CloseConnectionOnError(conn);

						if (se.SocketErrorCode == SocketError.TimedOut)
						{
							exception = new AerospikeException.Timeout(policy, true);
							isClientTimeout = true;
							commandMetricsClientTimeout = true;
							node.AddTimeout(ns);
						}
						else
						{
							exception = new AerospikeException.Connection(se);
							isClientTimeout = false;
							commandMetricsClientTimeout = false;
							node.AddError(ns);
						}
					}
					catch (IOException ioe)
					{
						if (!staleRetry && IsStaleConnection(ioe, commandSentCounter != sentCounter) &&
							node.CloseStaleConnection(conn))
						{
							staleRetry = true;
							staleBytesOut += attemptBytesOut;
							continue;
						}

						if (conn.IsTlsFirstReadConnectionFailure(ioe))
						{
							commandSentCounter = sentCounter;
						}

						// On Linux, a receive timeout is often IOException wrapping SocketException
						// TimedOut (Windows raises SocketException directly). Treat that as a client
						// timeout so retries, error-rate, and the thrown exception match SocketException.
						if (Connection.IsSocketTimeout(ioe))
						{
							node.CloseConnectionOnError(conn);
							exception = new AerospikeException.Timeout(policy, true);
							isClientTimeout = true;
							commandMetricsClientTimeout = true;
							node.AddTimeout(ns);
						}
						else
						{
							// IO errors are considered temporary anomalies.  Retry.
							// Log.info("IOException: " + tranId + ',' + node + ',' + sequence + ',' + iteration);
							node.CloseConnection(conn);
							exception = new AerospikeException.Connection(ioe);
							isClientTimeout = false;
							commandMetricsClientTimeout = false;
							node.AddError(ns);
						}
					}
					catch (Exception)
					{
						// All other exceptions are considered fatal.  Do not retry.
						// Close socket to flush out possible garbage.  Do not put back in pool.
						node.CloseConnectionOnError(conn);
						// The outer catch adds the node error count. Count it once.
						commandMetricsAttempt?.TryFail(
							node,
							new AerospikeException("Command failed"),
							false);
						throw;
					}
				}
				catch (SocketException se)
				{
					// This exception might happen after initial connection succeeded, but
					// user login failed with a socket error.  Retry.
					if (se.SocketErrorCode == SocketError.TimedOut)
					{
						exception = new AerospikeException.Timeout(policy, true);
						isClientTimeout = true;
						commandMetricsClientTimeout = true;
						node.AddTimeout(ns);
					}
					else
					{
						exception = new AerospikeException.Connection(se);
						isClientTimeout = false;
						commandMetricsClientTimeout = false;
						node.AddError(ns);
					}
				}
				catch (IOException ioe)
				{
					// Same Linux receive-timeout shape as the inner IOException handler.
					if (Connection.IsSocketTimeout(ioe))
					{
						exception = new AerospikeException.Timeout(policy, true);
						isClientTimeout = true;
						commandMetricsClientTimeout = true;
						node.AddTimeout(ns);
					}
					else
					{
						// IO errors are considered temporary anomalies.  Retry.
						// Log.info("IOException: " + tranId + ',' + node + ',' + sequence + ',' + iteration);
						exception = new AerospikeException.Connection(ioe);
						isClientTimeout = false;
						commandMetricsClientTimeout = false;
						node.AddError(ns);
					}
				}
				catch (Connection.ReadTimeout)
				{
					// Connection already handled.
					exception = new AerospikeException.Timeout(policy, true);
					isClientTimeout = true;
					commandMetricsClientTimeout = true;
					node.AddTimeout(ns);
				}
				catch (AerospikeException.Connection ce)
				{
					// Socket connection error has occurred. Retry.
					exception = ce;
					isClientTimeout = false;
					commandMetricsClientTimeout = false;
					node.AddError(ns);
				}
				catch (AerospikeException.Backoff be)
				{
					// Node is in backoff State. Retry, hopefully on another node.
					exception = be;
					isClientTimeout = false;
					commandMetricsClientTimeout = false;
					node.AddError(ns);
				}
				catch (AerospikeException ae)
				{
					ae.Node = node;
					ae.Policy = policy;
					ae.Iteration = iteration;
					ae.SetInDoubt(IsWrite(), commandSentCounter);
					node.AddError(ns);
					commandMetricsAttempt?.TryFail(node, ae, false);
					throw;
				}
				catch (Exception e)
				{
					node.AddError(ns);
					commandMetricsAttempt?.TryFail(
						node,
						new AerospikeException(e),
						false);
					throw;
				}

				commandMetricsAttempt?.TryFail(
					node,
					exception,
					commandMetricsClientTimeout);

				// Check maxRetries.
				if (iteration > maxRetries)
				{
					break;
				}

				if (totalTimeout > 0)
				{
					// Check for total timeout.
					long remaining = (long)deadline.Subtract(DateTime.UtcNow).TotalMilliseconds - policy.sleepBetweenRetries;

					if (remaining <= 0)
					{
						break;
					}

					if (remaining < totalTimeout)
					{
						totalTimeout = (int)remaining;

						if (socketTimeout > totalTimeout)
						{
							socketTimeout = totalTimeout;
						}
					}
				}

				if (!isClientTimeout && policy.sleepBetweenRetries > 0)
				{
					// Sleep before trying again.
					Util.Sleep(policy.sleepBetweenRetries);
				}

				iteration++;
				staleRetry = false;

				if (!PrepareRetry(isClientTimeout || exception.Result != ResultCode.SERVER_NOT_AVAILABLE))
				{
					// Batch may be retried in separate commands.
					if (RetryBatch(cluster, socketTimeout, totalTimeout, deadline, iteration, commandSentCounter))
					{
						// Batch was retried in separate commands.  Complete this command.
						return;
					}
				}

				cluster.AddRetry();
				AddCommandMetricsRetry();
			}

			// Retries have been exhausted.  Throw last exception.
			if (isClientTimeout)
			{
				exception = new AerospikeException.Timeout(policy, true);
			}
			exception.Node = node;
			exception.Policy = policy;
			exception.Iteration = iteration;
			exception.SetInDoubt(IsWrite(), commandSentCounter);
			throw exception;
		}

		/// <summary>
		/// A batch retry on the same node continues the timer of its sub-batch, so one latency
		/// sample covers the retries. A retry on another node starts a new timer. An unsampled
		/// call has no attempt, so the carried start stays 0 and no clock is read.
		/// </summary>
		private MetricsAttempt BeginCommandAttempt(Node node)
		{
			if (metricsLatencyType != LatencyType.BATCH)
			{
				return metricsCall.BeginAttempt(ns, metricsNamespaces, metricsLatencyType);
			}

			MetricsAttempt attempt = metricsCall.BeginAttempt(
				ns,
				metricsNamespaces,
				metricsLatencyType,
				node == subBatchNode ? subBatchStart : 0);
			subBatchNode = node;
			subBatchStart = attempt?.StartTimestamp ?? 0;
			return attempt;
		}

		private protected void StartCommandMetrics()
		{
			if (commandMetricsStarted)
			{
				return;
			}
			commandMetricsStarted = true;

			if (origin == CommandOrigin.Internal && metricsCall?.CountOnly != true)
			{
				return;
			}

			LatencyType type = GetLatencyType();

			if (type == LatencyType.NONE)
			{
				return;
			}

			metricsLatencyType = type;
			metricsCall ??= cluster.BeginStandaloneMetricsCall(type);

			if (type == LatencyType.QUERY)
			{
				queryMetrics = cluster.BeginQueryMetrics(metricsCall);

				if (queryMetrics != null)
				{
					queryMetrics.AddQueryServers(1);
					queryServerMetrics = true;
				}
			}
		}

		protected internal sealed override int SizeBuffer()
		{
			dataBuffer = ThreadLocalData.GetBuffer();

			if (dataOffset > dataBuffer.Length)
			{
				dataBuffer = ThreadLocalData.ResizeBuffer(dataOffset);
			}
			dataOffset = 0;
			return dataBuffer.Length;
		}

		protected internal void SizeBuffer(int size)
		{
			if (size > dataBuffer.Length)
			{
				dataBuffer = ThreadLocalData.ResizeBuffer(size);
			}
		}

		protected internal sealed override void End()
		{
			// Write total size of message.
			ulong size = ((ulong)dataOffset - 8) | (CL_MSG_VERSION << 56) | (AS_MSG_TYPE << 48);
			ByteUtil.LongToBytes(size, dataBuffer, 0);
		}

		protected internal void ParseHeader(Node node, Connection conn)
		{
			int bytesIn = 0;

			// Read header.
			try
			{
				conn.ReadFully(dataBuffer, 8, Command.STATE_READ_HEADER, deadline);
			}
			catch (Connection.ReadTimeout timeout)
			{
				AddCommandMetricsBytes(timeout.offset, 0);
				throw;
			}
			bytesIn += 8;

			long sz = ByteUtil.BytesToLong(dataBuffer, 0);
			int receiveSize = (int)(sz & 0xFFFFFFFFFFFFL);

			if (receiveSize <= 0)
			{
				throw new AerospikeException("Invalid receive size: " + receiveSize);
			}

			SizeBuffer(receiveSize);
			try
			{
				conn.ReadFully(dataBuffer, receiveSize, Command.STATE_READ_DETAIL, deadline);
			}
			catch (Connection.ReadTimeout timeout)
			{
				AddCommandMetricsBytes(bytesIn + timeout.offset, 0);
				throw;
			}
			bytesIn += receiveSize;
			AddCommandMetricsBytes(bytesIn, 0);
			conn.UpdateLastUsed();

			ulong type = (ulong)(sz >> 48) & 0xff;

			if (type == Command.AS_MSG_TYPE)
			{
				dataOffset = 5;
			}
			else if (type == Command.MSG_TYPE_COMPRESSED)
			{
				int usize = (int)ByteUtil.BytesToLong(dataBuffer, 0);
				byte[] ubuf = new byte[usize];

				ByteUtil.Decompress(dataBuffer, 8, receiveSize, ubuf, usize);
				dataBuffer = ubuf;
				dataOffset = 13;
			}
			else
			{
				throw new AerospikeException("Invalid proto type: " + type + " Expected: " + Command.AS_MSG_TYPE);
			}

			this.resultCode = dataBuffer[dataOffset] & 0xFF;
			dataOffset++;
			this.generation = ByteUtil.BytesToInt(dataBuffer, dataOffset);
			dataOffset += 4;
			this.expiration = ByteUtil.BytesToInt(dataBuffer, dataOffset);
			dataOffset += 8;
			this.fieldCount = ByteUtil.BytesToShort(dataBuffer, dataOffset);
			dataOffset += 2;
			this.opCount = ByteUtil.BytesToShort(dataBuffer, dataOffset);
			dataOffset += 2;
		}

		private protected void AddCommandMetricsBytes(long bytesIn, long bytesOut)
		{
			commandMetricsAttempt?.AddBytes(bytesIn, bytesOut);
		}

		private protected sealed override BatchRowBytes RowBytes => commandMetricsAttempt?.RowBytes;

		private protected void SetMetricsNamespaces(
			IReadOnlyList<string> namespaces)
		{
			metricsNamespaces = namespaces;
		}

		private protected void RecordBatchRecordFailure(
			Node node,
			string recordNamespace,
			int recordResultCode)
		{
			commandMetricsAttempt?.RecordBatchRecordFailure(
				node,
				recordNamespace,
				recordResultCode);
		}

		private protected virtual void RecordResultMetrics(Node node)
		{
		}

		/// <summary>
		/// Make this command a batch node command that shares the call and the type of its
		/// parent. The namespace of the node comes from the command itself.
		/// </summary>
		private protected void ShareCommandMetrics(SyncCommand parent)
		{
			metricsCall = parent.metricsCall;
			metricsLatencyType = parent.metricsLatencyType;
			commandMetricsStarted = true;
		}

		private protected void DelegateCommandMetrics()
		{
			CompleteQueryServerMetrics();
		}

		private protected void AddCommandMetricsRetry()
		{
			if (metricsLatencyType != LatencyType.NONE)
			{
				metricsCall.AddRetry();
			}
		}

		private void CompleteQueryServerMetrics()
		{
			if (queryServerMetrics)
			{
				queryServerMetrics = false;
				queryMetrics.AddQueryServers(-1);
			}
		}

		protected internal sealed override void SetLength(int length)
		{
			dataOffset = length;
		}

		// Do nothing by default. Write commands will override this method.
		protected internal virtual void OnInDoubt()
		{

		}

		protected internal virtual bool RetryBatch
		(
			Cluster cluster,
			int socketTimeout,
			int totalTimeout,
			DateTime deadline,
			int iteration,
			int commandSentCounter
		)
		{
			// Override this method in batch to regenerate node assignments.
			return false;
		}

		protected internal virtual bool IsWrite()
		{
			return false;
		}

		/// <summary>
		/// True when a pooled connection failed before any response was read (or a write failed to
		/// send), so the same attempt can run on a fresh connection without consuming a retry.
		/// </summary>
		private bool IsStaleConnection(Exception e, bool sent)
		{
			if (sent && (IsWrite() || !IsConnectionReset(e)))
			{
				return false;
			}

			if (totalTimeout > 0)
			{
				long remaining = (long)deadline.Subtract(DateTime.UtcNow).TotalMilliseconds;

				if (remaining <= 0)
				{
					return false;
				}

				if (remaining < totalTimeout)
				{
					totalTimeout = (int)remaining;

					if (socketTimeout > totalTimeout)
					{
						socketTimeout = totalTimeout;
					}
				}
			}

			return true;
		}

		private static bool IsConnectionReset(Exception e)
		{
			if (e is SocketException se)
			{
				return se.SocketErrorCode == SocketError.ConnectionReset ||
					se.SocketErrorCode == SocketError.ConnectionAborted ||
					se.SocketErrorCode == SocketError.Shutdown;
			}

			string message = e.Message;
			return message != null && message.Contains("reset", StringComparison.OrdinalIgnoreCase);
		}

		protected virtual bool IsSingle()
		{
			return true;
		}

		protected internal abstract Node GetNode();

		protected abstract LatencyType GetLatencyType();
		protected internal abstract void WriteBuffer();
		protected internal abstract void ParseResult(Node node, Connection conn);
		protected internal abstract bool PrepareRetry(bool timeout);
	}
}
