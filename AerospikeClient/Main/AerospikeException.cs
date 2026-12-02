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
using System.Collections.ObjectModel;
using System.Text;
using static Aerospike.Client.CommitError;
using static Aerospike.Client.SubCode;

namespace Aerospike.Client
{
	/// <summary>
	/// Aerospike exceptions that can be thrown from the client.
	/// </summary>
	public class AerospikeException : Exception
	{
		protected Node node;
		protected Policy policy;
		protected int resultCode = ResultCode.CLIENT_ERROR;
		protected int subCode = NONE;
		protected ExpressionTrace expTrace = null;
		protected int iteration = -1;
		protected bool inDoubt;

		public AerospikeException(int resultCode, string message, Exception inner = null)
			: base(message ?? string.Empty, inner)
		{
			this.resultCode = resultCode;
		}

		public AerospikeException(int resultCode, string message, int subCode, ExpressionTrace expTrace, Exception inner = null)
			: base(message ?? string.Empty, inner)
		{
			this.resultCode = resultCode;
			this.subCode = subCode;
			this.expTrace = expTrace;
		}

		public AerospikeException(int resultCode, Exception e)
			: base(e?.Message ?? string.Empty, e)
		{
			this.resultCode = resultCode;
		}

		public AerospikeException(int resultCode, string message)
			: base(message ?? string.Empty)
		{
			this.resultCode = resultCode;
		}

		public AerospikeException(int resultCode)
			: base("")
		{
			this.resultCode = resultCode;
		}

		public AerospikeException(int resultCode, bool inDoubt, Exception inner = null)
			: base(string.Empty, inner)
		{
			this.resultCode = resultCode;
			this.inDoubt = inDoubt;
		}

		public AerospikeException(string message, Exception e)
			: base(message, e)
		{
		}

		public AerospikeException(string message)
			: base(message)
		{
		}

		public AerospikeException(Exception e)
			: base(e.Message, e)
		{
		}

		/// <summary>
		/// Return error message string.
		/// </summary>
		public override string Message
		{
			get
			{
				StringBuilder sb = new(512);

				sb.Append("Error ");
				sb.Append(resultCode);
				sb.Append(',');
				sb.Append(subCode);

				if (iteration >= 0)
				{
					sb.Append(',');
					sb.Append(iteration);
				}

				if (policy != null)
				{
					sb.Append(',');
					sb.Append(policy.socketTimeout);
					sb.Append(',');
					sb.Append(policy.totalTimeout);
					sb.Append(',');
					sb.Append(policy.maxRetries);
				}

				if (inDoubt)
				{
					sb.Append(",inDoubt");
				}

				if (node != null)
				{
					sb.Append(',');
					sb.Append(node.ToString());
				}

				sb.Append(": ");
				sb.Append(BaseMessage);
				return sb.ToString();
			}
		}

		/// <summary>
		/// Return base message without extra metadata.
		/// </summary>
		public string BaseMessage
		{
			get
			{
				string message = base.Message;
				return (message != null && message.Length > 0) ? message : ResultCode.GetResultString(resultCode);
			}
		}

		/// <summary>
		/// Should connection be put back into pool.
		/// </summary>
		public bool KeepConnection()
		{
			return ResultCode.KeepConnection(resultCode);
		}

		/// <summary>
		/// Last node used.
		/// </summary>
		public Node Node
		{
			get
			{
				return node;
			}
			set
			{
				node = value;
			}
		}

		/// <summary>
		/// Signal the Newtonsoft JSON serializer that Node should not be serialized.
		/// There is no need to call this method directly.
		/// </summary>
		public bool ShouldSerializeNode()
		{
			return false;
		}

		/// <summary>
		/// Command policy.
		/// </summary>
		public Policy Policy
		{
			get
			{
				return policy;
			}
			set
			{
				policy = value;
			}
		}

		/// <summary>
		/// Get integer result code.
		/// </summary>
		public int Result
		{
			get
			{
				return resultCode;
			}
		}

		/// <summary>
		/// Server-supplied error subcode, or <see cref="Aerospike.Client.SubCode.NONE"/>
		/// when the server did not return one.
		/// </summary>
		public int SubCode => subCode;

		/// <summary>
		/// Get the server-supplied expression trace, or <c>null</c> when absent.
		/// </summary>
		/// <remarks>
		/// Populated only at error-detail verbosity 3 (see
		/// <see cref="Policy.errorDetailVerbosity"/>) when an expression fails to build,
		/// evaluate, or match. Build failures carry <see cref="ResultCode.PARAMETER_ERROR"/>;
		/// evaluation traces can additionally describe fault, false, and absent outcomes.
		/// Returns <c>null</c> when the server did not attach a trace. See
		/// <see cref="ExpressionTrace"/>.
		/// </remarks>
		public ExpressionTrace ExpTrace => expTrace;

		/// <summary>
		/// Number of attempts before failing.
		/// </summary>
		public int Iteration
		{
			get
			{
				return iteration;
			}
			set
			{
				iteration = value;
			}
		}

		/// <summary>
		/// Is it possible that write command may have completed.
		/// </summary>
		public bool InDoubt
		{
			get
			{
				return inDoubt;
			}
		}

		/// <summary>
		/// Set whether it is possible that the write command may have completed
		/// even though this exception was generated.  This may be the case when a 
		/// client error occurs (like timeout) after the command was sent to the server.
		/// </summary>
		internal void SetInDoubt(bool isWrite, int commandSentCounter)
		{
			if (isWrite && (commandSentCounter > 1 || (commandSentCounter == 1 && (resultCode == ResultCode.TIMEOUT || resultCode <= 0))))
			{
				this.inDoubt = true;
			}
		}

		/// <summary>
		/// Sets inDoubt value to inDoubt
		/// </summary>
		internal AerospikeException SetInDoubt(bool inDoubt)
		{
			this.inDoubt = inDoubt;
			return this;
		}

		/// <summary>
		/// Exception thrown when database request expires before completing.
		/// </summary>
		public sealed class Timeout : AerospikeException
		{
			/// <summary>
			/// Socket idle timeout in milliseconds.
			/// </summary>
			public int socketTimeout;

			/// <summary>
			/// Total timeout in milliseconds.
			/// </summary>
			public int totalTimeout;

			/// <summary>
			/// If true, client initiated timeout.  If false, server initiated the timeout.
			/// </summary>
			public bool client;

			/// <summary>
			/// Create timeout exception.
			/// </summary>
			public Timeout(int totalTimeout, bool inDoubt, Exception inner = null)
				: base(ResultCode.TIMEOUT, inDoubt, inner)
			{
				this.socketTimeout = 0;
				this.totalTimeout = totalTimeout;
				this.client = true;
			}

			/// <summary>
			/// Create timeout exception with statistics.
			/// </summary>
			public Timeout(Policy policy, bool client, Exception inner = null)
				: base(ResultCode.TIMEOUT, inner)
			{
				this.socketTimeout = policy.socketTimeout;
				this.totalTimeout = policy.totalTimeout;
				this.client = client;
			}

			/// <summary>
			/// Create timeout exception with policy and iteration.
			/// </summary>
			public Timeout(Policy policy, int iteration, Exception inner = null)
				: base(ResultCode.TIMEOUT, inner)
			{
				base.node = node;
				base.iteration = iteration;
				this.socketTimeout = policy.socketTimeout;
				this.totalTimeout = policy.totalTimeout;
				this.client = true;
			}

			/// <summary>
			/// Get timeout message with statistics.
			/// </summary>
			public override string Message
			{
				get
				{
					if (iteration == -1)
					{
						return "Client timeout: " + totalTimeout;
					}

					StringBuilder sb = new(512);

					if (client)
					{
						sb.Append("Client");
					}
					else
					{
						sb.Append("Server");
					}
					sb.Append(" timeout:");
					sb.Append(" iteration=");
					sb.Append(iteration);
					sb.Append(" socket=");
					sb.Append(socketTimeout);
					sb.Append(" total=");
					sb.Append(totalTimeout);

					if (policy != null)
					{
						sb.Append(" maxRetries=");
						sb.Append(policy.maxRetries);
					}
					sb.Append(" node=");
					sb.Append(node);
					sb.Append(" inDoubt=");
					sb.Append(inDoubt);
					return sb.ToString();
				}
			}
		}

		/// <summary>
		/// Exception thrown when a default serialization error occurs.
		/// </summary>
		public sealed class Serialize : AerospikeException
		{
			/// <summary>
			/// Create serialize exception.
			/// </summary>
			public Serialize(Exception e)
				: base(ResultCode.SERIALIZE_ERROR, e)
			{
			}

			/// <summary>
			/// Create serialize exception with additional string message.
			/// </summary>
			public Serialize(string message)
				: base(ResultCode.SERIALIZE_ERROR, message)
			{
			}
		}

		/// <summary>
		/// Exception thrown when client can't parse data returned from server.
		/// </summary>
		public sealed class Parse : AerospikeException
		{
			/// <summary>
			/// Create parse exception.
			/// </summary>
			public Parse(string message)
				: base(ResultCode.PARSE_ERROR, message)
			{
			}
		}

		/// <summary>
		/// Exception thrown when client can't connect to the server.
		/// </summary>
		public sealed class Connection : AerospikeException
		{
			/// <summary>
			/// Create connection exception with string message.
			/// </summary>
			public Connection(string message)
				: base(ResultCode.SERVER_NOT_AVAILABLE, message)
			{
			}

			/// <summary>
			/// Create connection exception with underlying exception.
			/// </summary>
			public Connection(Exception e)
				: base(ResultCode.SERVER_NOT_AVAILABLE, e)
			{
			}

			/// <summary>
			/// Create connection exception with resultCode and message.
			/// </summary>
			public Connection(int resultCode, string message)
				: base(resultCode, message)
			{
			}
		}

		/// <summary>
		/// Exception thrown when chosen node is not active.
		/// </summary>
		public sealed class InvalidNode : AerospikeException
		{
			/// <summary>
			/// Create invalid node exception.
			/// </summary>
			public InvalidNode(int clusterSize, Partition partition)
				: base(ResultCode.INVALID_NODE_ERROR,
					(clusterSize == 0) ? "Cluster is empty" : "Node not found for partition " + partition)
			{
			}

			/// <summary>
			/// Create invalid node exception from partition id.
			/// </summary>
			public InvalidNode(int partitionId)
				: base(ResultCode.INVALID_NODE_ERROR, "Node not found for partition " + partitionId)
			{
			}

			/// <summary>
			/// Create invalid node exception.
			/// </summary>
			public InvalidNode(String message)
				: base(ResultCode.INVALID_NODE_ERROR, message)
			{
			}
		}

		/// <summary>
		/// Exception thrown when the address translator has no mapping for a server advertised endpoint
		/// and <see cref="ClientPolicy.translationOnMiss"/> is
		/// <see cref="TranslationMissMode.STRICT"/>. No node is created for the
		/// endpoint. Not retryable.
		/// </summary>
		public sealed class TranslationMiss : AerospikeException
		{
			/// <summary>
			/// Create translation miss exception.
			/// </summary>
			public TranslationMiss(Endpoint advertised, string translator)
				: base(ResultCode.TRANSLATION_MISS, "Address translator " + translator + " has no mapping for node " +
					advertised.nodeName + " advertised address " + advertised.host + ':' + advertised.port + " in the " +
					(advertised.sourceList == Endpoint.SourceList.ALTERNATE ? "alternate" : "standard") +
					" list. Add a mapping for that endpoint or node, or set translation.on_miss to pass_through")
			{
			}
		}

		/// <summary>
		/// Exception thrown when a peer's translated address has the same host and port as another peer
		/// in the same peers reply or as a live node with a different node name. The shared address is
		/// skipped and the next address is tried; if none remain, the node is not added. Not retryable.
		/// </summary>
		public sealed class TranslationCollision : AerospikeException
		{
			private const int MaxListed = 3;

			/// <summary>
			/// Collision of a node's address with one other node.
			/// </summary>
			public TranslationCollision(string nodeName, string otherNodeName, Host host, string translator)
				: this(nodeName, new List<Host> { host }, new List<string> { otherNodeName }, translator)
			{
			}

			/// <summary>
			/// Collision of every address of a node. <paramref name="otherNodeNames"/>[i] is the node
			/// that also has <paramref name="hosts"/>[i].
			/// </summary>
			public TranslationCollision(
				string nodeName,
				IList<Host> hosts,
				IList<string> otherNodeNames,
				string translator)
				: this(nodeName, hosts, otherNodeNames, Array.Empty<Host>(), translator)
			{
			}

			/// <summary>
			/// Collision of a node that stopped on an address another node already answers at.
			/// </summary>
			public TranslationCollision(
				string nodeName,
				IList<Host> hosts,
				IList<string> otherNodeNames,
				IList<Host> notTried,
				string translator)
				: base(ResultCode.TRANSLATION_COLLISION,
					CollisionMessage(nodeName, hosts, otherNodeNames, notTried, translator))
			{
			}

			private static string CollisionMessage(
				string nodeName,
				IList<Host> hosts,
				IList<string> otherNodeNames,
				IList<Host> notTried,
				string translator)
			{
				StringBuilder sb = new StringBuilder(200);
				sb.Append("Address translator ").Append(translator).Append(" left node ").Append(nodeName)
					.Append(" with no address of its own: ");

				int max = Math.Min(hosts.Count, MaxListed);

				for (int i = 0; i < max; i++)
				{
					if (i > 0)
					{
						sb.Append(", ");
					}

					Host host = hosts[i];
					sb.Append(host.name).Append(':').Append(host.port).Append(" is used by ")
						.Append(otherNodeNames[i]);
				}

				if (hosts.Count > max)
				{
					sb.Append(" and ").Append(hosts.Count - max).Append(" more");
				}

				if (notTried != null && notTried.Count > 0)
				{
					sb.Append(". Not tried: ");

					for (int i = 0; i < notTried.Count; i++)
					{
						if (i > 0)
						{
							sb.Append(", ");
						}

						Host host = notTried[i];
						sb.Append(host.name).Append(':').Append(host.port);
					}
				}

				sb.Append(". Give each node its own reachable address or mapping");
				return sb.ToString();
			}
		}

		/// <summary>
		/// Exception thrown when <see cref="ClientPolicy.useServicesAlternate"/>
		/// is true and a node has no alternate-access-address. No node is created for it. Not retryable.
		/// </summary>
		public sealed class AlternateAddressMissing : AerospikeException
		{
			/// <summary>
			/// Create alternate address missing exception.
			/// </summary>
			public AlternateAddressMissing(string nodeName, Host host)
				: base(ResultCode.ALTERNATE_ADDRESS_MISSING, "Node " + nodeName +
					(host != null ? " " + host : "") +
					" has no alternate-access-address and useServicesAlternate is true. Configure " +
					"alternate-access-address on the server or set useServicesAlternate to false")
			{
			}
		}

		/// <summary>
		/// Exception thrown when namespace is invalid.
		/// </summary>
		public sealed class InvalidNamespace : AerospikeException
		{
			/// <summary>
			/// Create invalid namespace exception.
			/// </summary>
			public InvalidNamespace(String ns, int mapSize)
				: base(ResultCode.INVALID_NAMESPACE,
					(mapSize == 0) ? "Partition map empty" : "Namespace not found in partition map: " + ns)
			{
			}
		}

		/// <summary>
		/// Exception thrown when a batch exists method fails.
		/// </summary>
		public sealed class BatchExists : AerospikeException
		{
			public readonly bool[] exists;

			public BatchExists(bool[] exists, Exception e)
				: base(ResultCode.BATCH_FAILED, e)
			{
				this.exists = exists;
			}
		}

		/// <summary>
		/// Exception thrown when a batch read method fails.
		/// The records fields contains responses for key requests that succeeded and null
		/// records for key requests that failed.
		/// </summary>
		public sealed class BatchRecords : AerospikeException
		{
			public readonly Record[] records;

			public BatchRecords(Record[] records, Exception e)
				: base(ResultCode.BATCH_FAILED, e)
			{
				this.records = records;
			}
		}

		/// <summary>
		/// Exception thrown when a batch write method fails.
		/// The records fields contains responses for key requests that succeeded
		/// and result codes for key requests that failed.
		/// </summary>
		public sealed class BatchRecordArray : AerospikeException
		{
			public readonly BatchRecord[] records;

			public BatchRecordArray(BatchRecord[] records, Exception e)
				: base(ResultCode.BATCH_FAILED, e)
			{
				this.records = records;
			}

			public BatchRecordArray(BatchRecord[] records, string message, Exception e)
				: base(ResultCode.BATCH_FAILED, message, e)
			{
				this.records = records;
			}
		}

		/// <summary>
		/// Exception thrown when scan was terminated prematurely.
		/// </summary>
		public sealed class ScanTerminated : AerospikeException
		{
			/// <summary>
			/// Create scan terminated exception.
			/// </summary>
			public ScanTerminated()
				: base(ResultCode.SCAN_TERMINATED)
			{
			}

			/// <summary>
			/// Create scan terminated exception with underlying exception.
			/// </summary>
			public ScanTerminated(Exception e)
				: base(ResultCode.SCAN_TERMINATED, e)
			{
			}
		}

		/// <summary>
		/// Exception thrown when query was terminated prematurely.
		/// </summary>
		public sealed class QueryTerminated : AerospikeException
		{
			/// <summary>
			/// Create query terminated exception.
			/// </summary>
			public QueryTerminated()
				: base(ResultCode.QUERY_TERMINATED)
			{
			}

			/// <summary>
			/// Create query terminated exception with underlying exception.
			/// </summary>
			public QueryTerminated(Exception e)
				: base(ResultCode.QUERY_TERMINATED, e)
			{
			}
		}

		/// <summary>
		/// Exception thrown when asynchronous command was rejected because the 
		/// max concurrent database commands have been exceeded.
		/// </summary>
		public sealed class CommandRejected : Backoff
		{
			/// <summary>
			/// Create command rejected exception.
			/// </summary>
			public CommandRejected() : base(ResultCode.COMMAND_REJECTED)
			{
			}
		}

		/// <summary>
		/// Exception thrown when node is in backoff mode due to excessive
		/// number of errors.
		/// </summary>
		public class Backoff : AerospikeException
		{
			/// <summary>
			/// Create backoff exception.
			/// </summary>
			public Backoff(int resultCode) : base(resultCode)
			{
			}
		}

		/// <summary>
		/// Exception thrown when a transaction commit fails.
		/// Commit Exception has similar behavior to AggregateException. 
		/// <see cref="InnerExceptions"/> might be populated if mutliple exceptions contribute to the failure. 
		/// </summary>
		public sealed class Commit : AerospikeException
		{
			/// <summary>
			/// Error status of the attempted commit.
			/// </summary>
			public readonly CommitErrorType Error;

			/// <summary>
			/// Verify result for each read key in the transaction. May be null if failure occurred before verify.
			/// </summary>
			public readonly BatchRecord[] VerifyRecords;

			/// <summary>
			/// Roll forward/backward result for each write key in the transaction. May be null if 
			/// failure occurred before roll forward/backward.
			/// </summary>
			public readonly BatchRecord[] RollRecords;

			private readonly Exception[] _innerExceptions; // Complete set of exceptions.

			public Commit(CommitErrorType error, BatchRecord[] verifyRecords, BatchRecord[] rollRecords)
				: base(ResultCode.TXN_FAILED, CommitErrorToString(error))
			{
				this.Error = error;
				this.VerifyRecords = verifyRecords;
				this.RollRecords = rollRecords;
				_innerExceptions = Array.Empty<Exception>();
			}

			public Commit(CommitErrorType error, BatchRecord[] verifyRecords, BatchRecord[] rollRecords, Exception innerException)
				: base(ResultCode.TXN_FAILED, CommitErrorToString(error), innerException)
			{
				this.Error = error;
				this.VerifyRecords = verifyRecords;
				this.RollRecords = rollRecords;
				_innerExceptions = new[] { innerException };
			}

			public Commit(CommitErrorType error, BatchRecord[] verifyRecords, BatchRecord[] rollRecords, Exception[] innerExceptions)
				: base(ResultCode.TXN_FAILED, CommitErrorToString(error), innerExceptions[0])
			{
				this.Error = error;
				this.VerifyRecords = verifyRecords;
				this.RollRecords = rollRecords;
				_innerExceptions = innerExceptions;
			}

			/// <summary>
			/// Get Commit message with records.
			/// </summary>
			public override string Message
			{
				get
				{
					StringBuilder sb = new(1024);
					RecordsToString(sb, "verify errors:", VerifyRecords);
					RecordsToString(sb, "roll errors:", RollRecords);
					return BaseMessage + sb.ToString();
				}
			}

			/// <summary>
			/// Gets a read-only collection of the <see cref="System.Exception"/> instances that caused the
			/// current exception.
			/// </summary>
			public ReadOnlyCollection<Exception> InnerExceptions => new ReadOnlyCollection<Exception>(_innerExceptions);
		}

		private static void RecordsToString(StringBuilder sb, String title, BatchRecord[] records)
		{
			if (records == null)
			{
				return;
			}

			int count = 0;

			foreach (BatchRecord br in records)
			{
				// Only show results with an error response.
				if (!(br.resultCode == ResultCode.OK || br.resultCode == ResultCode.NO_RESPONSE))
				{
					// Only show first 3 errors.
					if (count >= 3)
					{
						sb.Append(System.Environment.NewLine);
						sb.Append("...");
						break;
					}

					if (count == 0)
					{
						sb.Append(System.Environment.NewLine);
						sb.Append(title);
					}

					sb.Append(System.Environment.NewLine);
					sb.Append(br.key);
					sb.Append(',');
					sb.Append(br.resultCode);
					sb.Append(',');
					sb.Append(br.inDoubt);
					count++;
				}
			}
		}
	}
}
