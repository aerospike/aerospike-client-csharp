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
using System.Reflection;

namespace Aerospike.Client
{
	/// <summary>
	/// Query statement parameters.
	/// </summary>
	public sealed class Statement
	{
		internal string ns;
		internal string setName;
		internal string indexName;
		internal string[] binNames;
		internal Filter filter;
		internal Assembly resourceAssembly;
		internal string resourcePath;
		internal string packageName;
		internal string packageContents;
		internal string functionName;
		internal Value[] functionArgs;
		internal Operation[] operations;
		internal ulong taskId;
		internal long maxRecords;
		internal int recordsPerSecond;
		internal ReduceSpec<Record, Record>[] reduceSpecs;
		internal ReduceSpec<Record, Record> resolvedReduce;
		internal bool reduceResolved;
		internal string orderByBin;
		internal BinDataType orderByType;
		internal Order orderByOrder;
		internal bool orderBySet;
		internal string thenOrderByBin;
		internal BinDataType thenOrderByType;
		internal Order thenOrderByOrder;
		internal bool thenOrderBySet;
		internal bool topKSet;
		internal int topKLimitValue;

		/// <summary>
		/// Query namespace.
		/// </summary>
		public string Namespace
		{
			set { ns = value; }
			get { return ns; }
		}

		/// <summary>
		/// Set query namespace.
		/// </summary>
		public void SetNamespace(string ns)
		{
			this.ns = ns;
		}

		/// <summary>
		/// Optional query set name.
		/// </summary>
		public string SetName
		{
			set { setName = value; }
			get { return setName; }
		}

		/// <summary>
		/// Set optional query set name.
		/// </summary>
		public void SetSetName(string setName)
		{
			this.setName = setName;
		}

		/// <summary>
		/// Optional query index name.  If not set, the server
		/// will determine the index from the filter's bin name
		/// and data type of the operand.
		/// </summary>
		public string IndexName
		{
			set { indexName = value; }
			get { return indexName; }
		}

		/// <summary>
		/// Set optional query index name.  If not set, the server
		/// will determine the index from the filter's bin name
		/// and data type of the operand.
		/// </summary>
		public void SetIndexName(string indexName)
		{
			this.indexName = indexName;
		}

		/// <summary>
		/// Query bin names.
		/// </summary>
		public string[] BinNames
		{
			set { SetBinNames(value); }
			get { return binNames; }
		}

		/// <summary>
		/// Set query bin names for ops projection in queries.
		/// Mutually exclusive with <see cref="Operations"/>.
		/// </summary>
		public void SetBinNames(params string[] binNames)
		{
			this.binNames = binNames;
		}

		/// <summary>
		/// Optional query filter.  This filter is applied to the secondary index on query.
		/// Query index filters must reference a bin which has a secondary index defined.
		/// </summary>
		public Filter Filter
		{
			set { SetFilter(value); }
			get { return filter; }
		}

		/// <summary>
		/// Set optional query index filter.  This filter is applied to the secondary index on query.
		/// Query index filters must reference a bin which has a secondary index defined.
		/// </summary>
		public void SetFilter(Filter filter)
		{
			this.filter = filter;
		}

		/// <summary>
		/// Optional task id.
		/// </summary>
		public ulong TaskId
		{
			set { taskId = value; }
			get { return taskId; }
		}

		/// <summary>
		/// Set optional task id.
		/// </summary>
		public void SetTaskId(long taskId)
		{
			this.taskId = (ulong)taskId;
		}

		/// <summary>
		/// Maximum number of records returned (for foreground query) or processed
		/// (for background execute query). This number is divided by the number of nodes
		/// involved in the query. The actual number of records returned may be less than
		/// maxRecords if node record counts are small and unbalanced across nodes.
		/// <para>
		/// Default: 0 (do not limit record count)
		/// </para>
		/// </summary>
		public long MaxRecords
		{
			set { maxRecords = value; }
			get { return maxRecords; }
		}

		/// <summary>
		/// Limit returned records per second (rps) rate for each server.
		/// Do not apply rps limit if recordsPerSecond is zero (default).
		/// 
		/// RecordsPerSecond is supported in all primary and secondary index
		/// queries in server versions 6.0+. For background queries, RecordsPerSecond
		/// is bounded by the server config background-query-max-rps.
		/// </summary>
		public int RecordsPerSecond
		{
			set { recordsPerSecond = value; }
			get { return recordsPerSecond; }
		}

		/// <summary>
		/// Set returned records per second (rps) rate for each server.
		/// </summary>
		public void SetRecordsPerSecond(int recordsPerSecond)
		{
			this.recordsPerSecond = recordsPerSecond;
		}

		/// <summary>
		/// Set Lua aggregation function parameters for a Lua package located on the filesystem.  
		/// This function will be called on both the server and client for each selected item.
		/// </summary>
		/// <param name="packageName">server package where user defined function resides</param>
		/// <param name="functionName">aggregation function name</param>
		/// <param name="functionArgs">arguments to pass to function name, if any</param>
		public void SetAggregateFunction(string packageName, string functionName, params Value[] functionArgs)
		{
			this.packageName = packageName;
			this.functionName = functionName;
			this.functionArgs = functionArgs;
		}

		/// <summary>
		/// Set Lua aggregation function parameters for a Lua package located in an assembly resource.  
		/// This function will be called on both the server and client for each selected item.
		/// </summary>
		/// <param name="resourceAssembly">assembly where resource is located.  Current assembly can be obtained by: Assembly.GetExecutingAssembly()"</param>
		/// <param name="resourcePath">namespace path where Lua resource is located.  Example: Aerospike.Client.Resources.mypackage.lua</param>
		/// <param name="packageName">server package where user defined function resides</param>
		/// <param name="functionName">aggregation function name</param>
		/// <param name="functionArgs">arguments to pass to function name, if any</param>
		public void SetAggregateFunction(Assembly resourceAssembly, string resourcePath, string packageName, string functionName, params Value[] functionArgs)
		{
			this.resourceAssembly = resourceAssembly;
			this.resourcePath = resourcePath;
			this.packageName = packageName;
			this.functionName = functionName;
			this.functionArgs = functionArgs;
		}

		/// <summary>
		/// Set Lua aggregation function parameters for a Lua package located in a string with lua code.  
		/// This function will be called on both the server and client for each selected item.
		/// </summary>
		/// <param name="packageName">package name for package that contains aggregation function</param>
		/// <param name="packageContents">lua code associated with aggregation function.</param>
		/// <param name="functionName">aggregation function name</param>
		/// <param name="functionArgs">arguments to pass to function name, if any</param>
		public void SetAggregateFunction(string packageName, string packageContents, string functionName, params Value[] functionArgs)
		{
			this.packageName = packageName;
			this.packageContents = packageContents;
			this.functionName = functionName;
			this.functionArgs = functionArgs;
		}

		/// <summary>
		/// Assembly where resource is located.  Current assembly can be obtained by: Assembly.GetExecutingAssembly().
		/// Used by aggregate queries only.
		/// </summary>
		public Assembly ResourceAssembly
		{
			set { resourceAssembly = value; }
			get { return resourceAssembly; }
		}

		/// <summary>
		/// Namespace path where Lua resource is located.  Example: Aerospike.Client.Resources.mypackage.lua
		/// Used by aggregate queries only.
		/// </summary>
		public string ResourcePath
		{
			set { resourcePath = value; }
			get { return resourcePath; }
		}

		/// <summary>
		/// Server package where user defined function resides.
		/// Used by aggregate queries only.
		/// </summary>
		public string PackageName
		{
			set { packageName = value; }
			get { return packageName; }
		}

		/// <summary>
		/// String containing lua code that comprises a package.
		/// Used by aggregate queries only when aggregation function is defined in a string.
		/// </summary>
		public string PackageContents
		{
			set { packageContents = value; }
			get { return packageContents; }
		}

		/// <summary>
		/// Aggregation function name.
		/// Used by aggregate queries only.
		/// </summary>
		public string FunctionName
		{
			set { functionName = value; }
			get { return functionName; }
		}

		/// <summary>
		/// Arguments to pass to function name, if any.
		/// Used by aggregate queries only.
		/// </summary>
		public Value[] FunctionArgs
		{
			set { functionArgs = value; }
			get { return functionArgs; }
		}

		/// <summary>
		/// Operations to be performed on query/execute.
		/// <para>
		/// For foreground queries (<see cref="IAerospikeClient.Query(QueryPolicy, Statement)"/>), only read operations
		/// are allowed. Read operations act as ops projections, limiting which bins are returned.
		/// </para>
		/// <para>
		/// Basic read operations (<see cref="Operation.Get(string)"/>, <see cref="Operation.Get()"/>,
		/// <see cref="Operation.GetHeader()"/>) are supported on server versions prior to 8.1.2.
		/// Extended read operations (e.g., <see cref="ExpOperation.Read(string, Expression, ExpReadFlags)"/>,
		/// CDT read operations, bit read operations, HLL read operations) require server version 8.1.2+.
		/// </para>
		/// <para>
		/// For background execute (<see cref="IAerospikeClient.Execute(WritePolicy, Statement, Operation[])"/>), only write operations
		/// are allowed (e.g., <see cref="ExpOperation.Write"/>).
		/// </para>
		/// <para>
		/// Operations and <see cref="SetBinNames"/> are mutually exclusive. If both are set,
		/// the client will log a warning and ignore operations for foreground queries or ignore
		/// bin names for background execute. Setting both will become an error in a future release.
		/// </para>
		/// </summary>
		public Operation[] Operations
		{
			set { operations = value; }
			get { return operations; }
		}

		/// <summary>
		/// Set reduce spec(s) for this query. Accepts:
		/// <list type="bullet">
		/// <item>zero args - clear any reduce (stream all matching records; default behavior)</item>
		/// <item>one Top-K spec - e.g. <c>SetReduce(Reduce.TopK("d", BinDataType.DOUBLE, Order.ASC, 10))</c></item>
		/// <item>exactly one <see cref="Reduce.OrderBy"/> + one <see cref="Reduce.Limit"/> on the same bin -
		/// split Top-K, equivalent to single-key <c>Reduce.TopK</c></item>
		/// </list>
		/// Mutually exclusive with <see cref="SetAggregateFunction(string, string, Value[])"/>. Replaces any
		/// previously set reduce (this setter does not accumulate across calls, consistent with
		/// <see cref="Operations"/> and <see cref="SetBinNames"/>).
		/// <para>
		/// Not public for now - <see cref="SetOrderBy(string, BinDataType, Order)"/> + <see cref="SetTopK"/>
		/// are the only supported public entry points into the reduce framework while the API is still settling.
		/// </para>
		/// </summary>
		internal void SetReduce(params ReduceSpec<Record, Record>[] reduceSpecs)
		{
			this.reduceSpecs = reduceSpecs;
			this.resolvedReduce = null;
			this.reduceResolved = false;
			this.topKSet = false;
		}

		/// <summary>
		/// Return reduce spec(s) set by <see cref="SetReduce"/>.
		/// </summary>
		internal ReduceSpec<Record, Record>[] GetReduce()
		{
			return reduceSpecs;
		}

		/// <summary>
		/// Primary sort key for <see cref="SetTopK(int)"/>.
		/// <para>
		/// Calling this again replaces the primary key, clears any secondary key from
		/// <see cref="ThenOrderBy(string, BinDataType, Order)"/>, and keeps k when Top-K
		/// is already armed. Order-by without <see cref="SetTopK(int)"/> is sent to the
		/// server, which rejects it.
		/// </para>
		/// </summary>
		/// <param name="binName">bin name to order by</param>
		/// <param name="type">
		/// scalar type of <paramref name="binName"/>; Top-K accepts
		/// <see cref="BinDataType.INTEGER"/>, <see cref="BinDataType.DOUBLE"/>, or
		/// <see cref="BinDataType.BYTES"/>
		/// </param>
		/// <param name="order">sort direction</param>
		public void SetOrderBy(string binName, BinDataType type, Order order)
		{
			if (thenOrderBySet && Log.InfoEnabled())
			{
				Log.Info("SetOrderBy replaces primary key and clears thenOrderBy");
			}

			this.orderByBin = binName;
			this.orderByType = type;
			this.orderByOrder = order;
			this.orderBySet = true;
			ClearThenOrderBy();

			if (topKSet)
			{
				ApplyTopK(topKLimitValue);
			}
			else
			{
				ClearResolvedReduce();
			}
		}

		/// <summary>
		/// Secondary sort key for Top-K (tie-breaker).
		/// <para>
		/// Requires <see cref="SetOrderBy(string, BinDataType, Order)"/> first. Adds a
		/// tie-breaker after the primary key. A third key fails immediately. When Top-K
		/// is already armed, k is kept.
		/// </para>
		/// </summary>
		/// <param name="binName">bin name to order by</param>
		/// <param name="type">
		/// scalar type of <paramref name="binName"/>; Top-K accepts
		/// <see cref="BinDataType.INTEGER"/>, <see cref="BinDataType.DOUBLE"/>, or
		/// <see cref="BinDataType.BYTES"/>
		/// </param>
		/// <param name="order">sort direction</param>
		/// <exception cref="AerospikeException">
		/// with <see cref="ResultCode.PARSE_ERROR"/> when called before
		/// <see cref="SetOrderBy(string, BinDataType, Order)"/> ("thenOrderBy must follow orderBy")
		/// or when a third key is added ("orderBy supports at most two keys")
		/// </exception>
		public void ThenOrderBy(string binName, BinDataType type, Order order)
		{
			if (!orderBySet)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"thenOrderBy must follow orderBy");
			}

			if (thenOrderBySet)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"orderBy supports at most two keys");
			}

			this.thenOrderByBin = binName;
			this.thenOrderByType = type;
			this.thenOrderByOrder = order;
			this.thenOrderBySet = true;

			if (topKSet)
			{
				ApplyTopK(topKLimitValue);
			}
		}

		/// <summary>
		/// Ordered LIMIT k query, ranked by the order keys from
		/// <see cref="SetOrderBy(string, BinDataType, Order)"/> and optional
		/// <see cref="ThenOrderBy(string, BinDataType, Order)"/>. Calling this again
		/// replaces k. Validation runs when the query starts.
		/// <para>
		/// Every node in the cluster must support Top-K; otherwise the query fails with
		/// <see cref="ResultCode.PARSE_ERROR"/> before sending. Each node returns its best
		/// <paramref name="k"/> candidates and the client merges them with a bounded heap of
		/// size k (retained memory about k × projected record size).
		/// </para>
		/// <para>
		/// Project only the bins needed for ranking (and any bins required from the winners).
		/// With no projection, each node returns every bin for each candidate — including large
		/// vector bins. The client still receives up to nodes × k records per attempt even though
		/// it retains only k. Concurrent Top-K queries multiply that footprint; this release has
		/// no client-side concurrent Top-K or memory-budget policy. For heavy bins, run Top-K with
		/// a minimal projection and batch-read the winners afterward (records may change between
		/// the two steps).
		/// </para>
		/// <para>
		/// Nodes send results only after finishing their scan. Set
		/// <see cref="Policy.socketTimeout"/> longer than the expected run time (or 0 for no
		/// socket idle limit), and set <see cref="Policy.totalTimeout"/> as the query deadline.
		/// The client does not change the application's timeout policy, and does not retry a
		/// Top-K query after a node's reply is cut off — client or server
		/// <see cref="ResultCode.TIMEOUT"/>, <see cref="ResultCode.QUERY_TIMEOUT"/> (212,
		/// server query-max-run-time guardrail), or a connection close after the request was
		/// sent (<see cref="ResultCode.SERVER_NOT_AVAILABLE"/>, including the server's
		/// abandoned-response timeout) — each retry would restart a full scan on that node.
		/// Failures before send still retry like a plain query. When a node refuses the
		/// query because <c>order-by-jobs-limit</c> is exhausted, the application receives
		/// <see cref="ResultCode.FAIL_FORBIDDEN"/> (22) with the server detail text; the client
		/// does not backoff-retry that refusal. On timeout, connection close, or refusal the
		/// application receives the error and no records (results are delivered only after the
		/// merge completes into an ordered buffer of at most k, not streamed like an ordinary
		/// query).
		/// </para>
		/// </summary>
		/// <param name="k">maximum number of records to return, in [1, 1000]</param>
		/// <exception cref="AerospikeException">
		/// with <see cref="ResultCode.PARSE_ERROR"/> when <paramref name="k"/> is outside [1, 1000]
		/// </exception>
		public void SetTopK(int k)
		{
			if (k < 1 || k > 1000)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"topK must be in [1, 1000]; got " + k);
			}

			topKSet = true;
			topKLimitValue = k;

			if (orderBySet)
			{
				ApplyTopK(k);
			}
			else
			{
				ClearResolvedReduce();
			}
		}

		/// <summary>
		/// Return whether this statement has a Top-K specification.
		/// </summary>
		public bool HasTopK => topKSet;

		/// <summary>
		/// Return whether at least one order key is set via
		/// <see cref="SetOrderBy(string, BinDataType, Order)"/> or
		/// <see cref="ThenOrderBy(string, BinDataType, Order)"/>.
		/// Order-by without <see cref="SetTopK(int)"/> is sent to the server, which rejects it.
		/// </summary>
		public bool HasOrderBy => orderBySet;

		/// <summary>
		/// Whether ORDER_BY / TOP_K wire fields should be encoded for this node.
		/// Order-by without top-k is still sent so the server can reject it.
		/// </summary>
		internal bool ShouldSendOrderByFields(Node node) =>
			HasOrderBy && node != null && node.HasQueryOrderBy;

		/// <summary>
		/// Return the primary order-by bin name, or null when no order key is set.
		/// </summary>
		internal string TopKBin => orderBySet ? orderByBin : null;

		/// <summary>
		/// Return the primary order-by type when an order key is set.
		/// </summary>
		internal BinDataType TopKType => orderBySet ? orderByType : default;

		/// <summary>
		/// Return the primary order direction when an order key is set.
		/// </summary>
		internal Order TopKOrder => orderBySet ? orderByOrder : default;

		/// <summary>
		/// Return the secondary order-by bin name, or null when absent.
		/// </summary>
		internal string TopKThenBin => thenOrderBySet ? thenOrderByBin : null;

		/// <summary>
		/// Return whether a second order key is set.
		/// </summary>
		internal bool HasTopKThen => thenOrderBySet;

		/// <summary>
		/// Return the secondary order-by type when a second key is set.
		/// </summary>
		internal BinDataType TopKThenType => thenOrderBySet ? thenOrderByType : default;

		/// <summary>
		/// Return the secondary order direction when a second key is set.
		/// </summary>
		internal Order TopKThenOrder => thenOrderBySet ? thenOrderByOrder : default;

		/// <summary>
		/// Return the Top-K limit, or zero when Top-K is not set.
		/// </summary>
		internal int TopKLimit => topKSet ? topKLimitValue : 0;

		/// <summary>
		/// Validate the Top-K specification. Does nothing unless k is set.
		/// </summary>
		/// <exception cref="AerospikeException">
		/// with <see cref="ResultCode.PARSE_ERROR"/> when the specification is invalid
		/// </exception>
		internal void ValidateTopK()
		{
			if (!topKSet)
			{
				return;
			}

			if (!orderBySet)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K requires an order key; call SetOrderBy()");
			}

			ValidateOrderKey(orderByBin, orderByType);

			if (thenOrderBySet)
			{
				ValidateOrderKey(thenOrderByBin, thenOrderByType);

				if (orderByBin.Equals(thenOrderByBin))
				{
					throw new AerospikeException(ResultCode.PARSE_ERROR,
						"orderBy keys must use different bins");
				}
			}

			if (topKLimitValue < 1 || topKLimitValue > 1000)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"topK must be in [1, 1000]; got " + topKLimitValue);
			}

			if (maxRecords != 0)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K is incompatible with maxRecords");
			}

			if (functionName != null)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"orderBy is incompatible with aggregate UDFs; use the UDF's own reduce stage");
			}

			// Operation count is encoded as a uint16 on the wire; larger values wrap to 0.
			if (operations != null && operations.Length > ushort.MaxValue)
			{
				throw new AerospikeException(ResultCode.PARAMETER_ERROR,
					"Query operation count exceeds maximum of " + ushort.MaxValue);
			}

			RequireProjected(orderByBin);

			if (thenOrderBySet)
			{
				RequireProjected(thenOrderByBin);
			}

			// Ensure the combiner matches the validated keys / limit.
			ApplyTopK(topKLimitValue);
		}

		private void ApplyTopK(int k)
		{
			topKLimitValue = k;

			if (thenOrderBySet)
			{
				SetReduce(Reduce.TopK(
					orderByBin, orderByType, orderByOrder,
					thenOrderByBin, thenOrderByType, thenOrderByOrder,
					k));
			}
			else
			{
				SetReduce(Reduce.TopK(orderByBin, orderByType, orderByOrder, k));
			}

			// SetReduce clears topKSet; restore after installing the combiner.
			topKSet = true;
		}

		private void ClearThenOrderBy()
		{
			thenOrderByBin = null;
			thenOrderByType = default;
			thenOrderByOrder = default;
			thenOrderBySet = false;
		}

		private void ClearResolvedReduce()
		{
			reduceSpecs = null;
			resolvedReduce = null;
			reduceResolved = false;
		}

		private static void ValidateOrderKey(string bin, BinDataType type)
		{
			if (bin == null)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K order-by bin name must be 1-15 UTF-8 bytes without NUL");
			}

			int length = ByteUtil.EstimateSizeUtf8(bin);

			if (length == 0 || length > 15 || bin.IndexOf('\0') >= 0)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K order-by bin name must be 1-15 UTF-8 bytes without NUL");
			}

			if (type != BinDataType.INTEGER && type != BinDataType.DOUBLE && type != BinDataType.BYTES)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"orderBy type must be INTEGER, DOUBLE, or BYTES; got " + type);
			}
		}

		private void RequireProjected(string bin)
		{
			if (operations != null)
			{
				int matches = 0;

				foreach (Operation operation in operations)
				{
					if (bin.Equals(operation.binName))
					{
						matches++;
					}
				}

				if (matches == 0)
				{
					throw NotInProjection(bin);
				}

				if (matches > 1)
				{
					throw new AerospikeException(ResultCode.PARSE_ERROR,
						"orderBy bin '" + bin + "' is produced by more than one operation");
				}
				return;
			}

			if (binNames != null)
			{
				int matches = 0;

				foreach (string binName in binNames)
				{
					if (bin.Equals(binName))
					{
						matches++;
					}
				}

				if (matches == 0)
				{
					throw NotInProjection(bin);
				}

				if (matches > 1)
				{
					throw new AerospikeException(ResultCode.PARSE_ERROR,
						"orderBy bin '" + bin + "' is produced by more than one operation");
				}
			}
		}

		private static AerospikeException NotInProjection(string binName) =>
			new(ResultCode.PARSE_ERROR,
				"orderBy bin '" + binName +
				"' is not in projection; add it to the projection or remove the projection");

		/// <summary>
		/// Resolve the reduce spec(s) set by <see cref="SetReduce"/> into a single combiner usable by a
		/// query executor. Returns null if no reduce was set. Composes a split
		/// <see cref="Reduce.OrderBy"/> + <see cref="Reduce.Limit"/> pair into a single Top-K combiner.
		/// </summary>
		/// <exception cref="AerospikeException">
		/// with <see cref="ResultCode.PARSE_ERROR"/> if the reduce specs are not a single
		/// reducer or a valid orderBy/limit pair on the same bin
		/// </exception>
		internal ReduceSpec<Record, Record> ResolveReduce()
		{
			if (!reduceResolved)
			{
				resolvedReduce = ComputeResolveReduce();
				reduceResolved = true;
			}
			return resolvedReduce;
		}

		private ReduceSpec<Record, Record> ComputeResolveReduce()
		{
			if (reduceSpecs == null || reduceSpecs.Length == 0)
			{
				return null;
			}

			bool isSplit = reduceSpecs[0] is OrderByReduceSpec || reduceSpecs[0] is LimitReduceSpec;

			if (reduceSpecs.Length == 1 && !isSplit)
			{
				return reduceSpecs[0];
			}

			ReduceSpec<Record, Record> orderBy = null;
			ReduceSpec<Record, Record> limit = null;

			foreach (ReduceSpec<Record, Record> spec in reduceSpecs)
			{
				if (spec is OrderByReduceSpec)
				{
					if (orderBy != null)
					{
						throw new AerospikeException(ResultCode.PARSE_ERROR,
							"topK requires exactly one orderBy spec");
					}
					orderBy = spec;
				}
				else if (spec is LimitReduceSpec)
				{
					if (limit != null)
					{
						throw new AerospikeException(ResultCode.PARSE_ERROR,
							"topK requires exactly one limit spec");
					}
					limit = spec;
				}
				else
				{
					throw new AerospikeException(ResultCode.PARSE_ERROR,
						"Cannot mix topK parts (orderBy/limit) with other reducers");
				}
			}

			if (orderBy == null || limit == null)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"topK requires both an orderBy spec and a limit spec");
			}
			return TopKReduceSpec.Compose(orderBy, limit);
		}

		/// <summary>
		/// Return taskId if set by user. Otherwise return a new taskId.
		/// </summary>
		internal ulong PrepareTaskId()
		{
			return (taskId != 0) ? taskId : RandomShift.ThreadLocalInstance.NextLong();
		}
	}
}
