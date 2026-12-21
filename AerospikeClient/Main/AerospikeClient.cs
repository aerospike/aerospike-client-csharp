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
using System.Text;

namespace Aerospike.Client
{
	/// <summary>
	/// Instantiate an AerospikeClient object to access an Aerospike
	/// database cluster and perform database operations.
	/// <para>
	/// This client is thread-safe. One client instance should be used per cluster.
	/// Multiple threads should share this cluster instance.
	/// </para>
	/// <para>
	/// Your application uses this class API to perform database operations such as
	/// writing and reading records, and selecting sets of records. Write operations
	/// include specialized functionality such as append/prepend and arithmetic
	/// addition.
	/// </para>
	/// <para>
	/// Each record may have multiple bins, unless the Aerospike server nodes are
	/// configured as "single-bin". In "multi-bin" mode, partial records may be
	/// written or read by specifying the relevant subset of bins.
	/// </para>
	/// </summary>
	public class AerospikeClient : IDisposable, IAerospikeClient
	{
		//-------------------------------------------------------
		// Member variables.
		//-------------------------------------------------------

		protected internal Cluster cluster;

		protected internal string clientVersion;

		protected internal ClientPolicy clientPolicy;
		internal ClientPolicy clientPolicyBase;

		/// <summary>
		/// Default read policy that is used when read command policy is null.
		/// </summary>
		protected Policy readPolicyDefault;
		internal Policy mergedReadPolicyDefault;

		/// <summary>
		/// Default write policy that is used when write command policy is null.
		/// </summary>
		protected WritePolicy writePolicyDefault;
		internal WritePolicy mergedWritePolicyDefault;

		/// <summary>
		/// Default scan policy that is used when scan command policy is null.
		/// </summary>
		protected ScanPolicy scanPolicyDefault;
		internal ScanPolicy mergedScanPolicyDefault;

		/// <summary>
		/// Default query policy that is used when query command policy is null.
		/// </summary>
		protected QueryPolicy queryPolicyDefault;
		internal QueryPolicy mergedQueryPolicyDefault;

		/// <summary>
		/// Default parent policy used in batch read commands. Parent policy fields
		/// include socketTimeout, totalTimeout, maxRetries, etc...
		/// </summary>
		protected BatchPolicy batchPolicyDefault;
		internal BatchPolicy mergedBatchPolicyDefault;

		/// <summary>
		/// Default parent policy used in batch write commands. Parent policy fields
		/// include socketTimeout, totalTimeout, maxRetries, etc...
		/// </summary>
		protected BatchPolicy batchParentPolicyWriteDefault;
		internal BatchPolicy mergedBatchParentPolicyWriteDefault;

		/// <summary>
		/// Default write policy used in batch operate commands.
		/// Write policy fields include generation, expiration, durableDelete, etc...
		/// </summary>
		protected BatchWritePolicy batchWritePolicyDefault;
		internal BatchWritePolicy mergedBatchWritePolicyDefault;

		/// <summary>
		/// Default delete policy used in batch delete commands.
		/// </summary>
		protected BatchDeletePolicy batchDeletePolicyDefault;
		internal BatchDeletePolicy mergedBatchDeletePolicyDefault;

		/// <summary>
		/// Default user defined function policy used in batch UDF execute commands.
		/// </summary>
		protected BatchUDFPolicy batchUDFPolicyDefault;
		internal BatchUDFPolicy mergedBatchUDFPolicyDefault;

		/// <summary>
		/// Default transaction policy when verifying record versions in a batch on a commit.
		/// </summary>
		protected TxnVerifyPolicy txnVerifyPolicyDefault;
		internal TxnVerifyPolicy mergedTxnVerifyPolicyDefault;

		/// <summary>
		/// Default transaction policy when rolling the transaction records forward (commit)
		/// or back(abort) in a batch.
		/// </summary>
		protected TxnRollPolicy txnRollPolicyDefault;
		internal TxnRollPolicy mergedTxnRollPolicyDefault;

		/// <summary>
		/// Default info policy that is used when info command policy is null.
		/// </summary>
		protected InfoPolicy infoPolicyDefault;

		protected WritePolicy operatePolicyReadDefault;
		internal WritePolicy mergedOperatePolicyReadDefault;

		internal protected IConfigProvider configProvider;

		internal sealed class MergedPolicyBundle
		{
			internal readonly Policy Read;
			internal readonly WritePolicy Write;
			internal readonly ScanPolicy Scan;
			internal readonly QueryPolicy Query;
			internal readonly BatchPolicy BatchRead;
			internal readonly BatchPolicy BatchWriteParent;
			internal readonly BatchWritePolicy BatchWrite;
			internal readonly BatchDeletePolicy BatchDelete;
			internal readonly BatchUDFPolicy BatchUdf;
			internal readonly TxnVerifyPolicy TxnVerify;
			internal readonly TxnRollPolicy TxnRoll;
			internal readonly WritePolicy OperateRead;

			internal MergedPolicyBundle(AerospikeClient client, IConfigProvider provider)
			{
				Read = new Policy(client.readPolicyDefault, provider);
				Write = new WritePolicy(client.writePolicyDefault, provider);
				Scan = new ScanPolicy(client.scanPolicyDefault, provider);
				Query = new QueryPolicy(client.queryPolicyDefault, provider);
				BatchRead = BatchPolicy.MergeRead(client.batchPolicyDefault, provider);
				BatchWriteParent =
					BatchPolicy.MergeWrite(client.batchParentPolicyWriteDefault, provider);
				BatchWrite = new BatchWritePolicy(client.batchWritePolicyDefault, provider);
				BatchDelete = new BatchDeletePolicy(client.batchDeletePolicyDefault, provider);
				BatchUdf = new BatchUDFPolicy(client.batchUDFPolicyDefault, provider);
				TxnVerify = new TxnVerifyPolicy(client.txnVerifyPolicyDefault, provider);
				TxnRoll = new TxnRollPolicy(client.txnRollPolicyDefault, provider);
				OperateRead = new WritePolicy(client.operatePolicyReadDefault, provider);
			}
		}

		//-------------------------------------------------------
		// Constructors
		//-------------------------------------------------------

		/// <summary>
		/// Initialize Aerospike client.
		/// If the host connection succeeds, the client will:
		/// <list type="bullet">
		/// <item>Add host to the cluster map</item>
		/// <item>Request host's list of other nodes in cluster</item>
		/// <item>Add these nodes to cluster map</item>
		/// </list>
		/// <para>
		/// If the connection succeeds, the client is ready to process database requests.
		/// If the connection fails, the cluster will remain in a disconnected State
		/// until the server is activated.
		/// </para>
		/// </summary>
		/// <param name="hostname">host name</param>
		/// <param name="port">host port</param>
		/// <exception cref="AerospikeException">if host connection fails</exception>
		public AerospikeClient(string hostname, int port)
			: this(new ClientPolicy(), new Host(hostname, port))
		{
		}

		/// <summary>
		/// Initialize Aerospike client.
		/// The client policy is used to set defaults and size internal data structures.
		/// If the host connection succeeds, the client will:
		/// <list type="bullet">
		/// <item>Add host to the cluster map</item>
		/// <item>Request host's list of other nodes in cluster</item>
		/// <item>Add these nodes to cluster map</item>
		/// </list>
		/// <para>
		/// If the connection succeeds, the client is ready to process database requests.
		/// If the connection fails and the policy's failOnInvalidHosts is true, a connection 
		/// exception will be thrown. Otherwise, the cluster will remain in a disconnected State
		/// until the server is activated.
		/// </para>
		/// </summary>
		/// <param name="policy">client configuration parameters, pass in null for defaults</param>
		/// <param name="hostname">host name</param>
		/// <param name="port">host port</param>
		/// <exception cref="AerospikeException">if host connection fails</exception>
		public AerospikeClient(ClientPolicy policy, string hostname, int port)
			: this(policy, new Host(hostname, port))
		{
		}

		/// <summary>
		/// Initialize Aerospike client with suitable hosts to seed the cluster map.
		/// The client policy is used to set defaults and size internal data structures.
		/// For the first host connection that succeeds, the client will:
		/// <list type="bullet">
		/// <item>Add host to the cluster map</item>
		/// <item>Request host's list of other nodes in cluster</item>
		/// <item>Add these nodes to cluster map</item>
		/// </list>
		/// <para>
		/// In most cases, only one host is necessary to seed the cluster. The remaining hosts 
		/// are added as future seeds in case of a complete network failure.
		/// </para>
		/// <para>
		/// If one connection succeeds, the client is ready to process database requests.
		/// If all connections fail and the policy's failIfNotConnected is true, a connection 
		/// exception will be thrown. Otherwise, the cluster will remain in a disconnected State
		/// until the server is activated.
		/// </para>
		/// </summary>
		/// <param name="policy">client configuration parameters, pass in null for defaults</param>
		/// <param name="hosts">array of potential hosts to seed the cluster</param>
		/// <exception cref="AerospikeException">if all host connections fail</exception>
		public AerospikeClient(ClientPolicy policy, params Host[] hosts)
		{
			policy ??= new ClientPolicy();
			clientPolicyBase = new ClientPolicy(policy);
			clientPolicy = policy;
			this.readPolicyDefault = policy.readPolicyDefault;
			this.writePolicyDefault = policy.writePolicyDefault;
			this.scanPolicyDefault = policy.scanPolicyDefault;
			this.queryPolicyDefault = policy.queryPolicyDefault;
			this.batchPolicyDefault = policy.batchPolicyDefault;
			this.batchParentPolicyWriteDefault = policy.batchParentPolicyWriteDefault;
			this.batchWritePolicyDefault = policy.batchWritePolicyDefault;
			this.batchDeletePolicyDefault = policy.batchDeletePolicyDefault;
			this.batchUDFPolicyDefault = policy.batchUDFPolicyDefault;
			this.txnVerifyPolicyDefault = policy.txnVerifyPolicyDefault;
			this.txnRollPolicyDefault = policy.txnRollPolicyDefault;
			this.infoPolicyDefault = policy.infoPolicyDefault;
			this.operatePolicyReadDefault = new WritePolicy(this.readPolicyDefault);

			mergedReadPolicyDefault = this.readPolicyDefault;
			mergedWritePolicyDefault = this.writePolicyDefault;
			mergedScanPolicyDefault = this.scanPolicyDefault;
			mergedQueryPolicyDefault = this.queryPolicyDefault;
			mergedBatchPolicyDefault = this.batchPolicyDefault;
			mergedBatchParentPolicyWriteDefault = this.batchParentPolicyWriteDefault;
			mergedBatchWritePolicyDefault = this.batchWritePolicyDefault;
			mergedBatchDeletePolicyDefault = this.batchDeletePolicyDefault;
			mergedBatchUDFPolicyDefault = this.batchUDFPolicyDefault;
			mergedTxnVerifyPolicyDefault = this.txnVerifyPolicyDefault;
			mergedTxnRollPolicyDefault = this.txnRollPolicyDefault;
			mergedOperatePolicyReadDefault = this.operatePolicyReadDefault;

			string configPath = YamlConfigProvider.GetConfigPath();
			if (configPath != null)
			{
				configProvider = YamlConfigProvider.CreateConfigProvider(configPath, this);
			}
			else
			{
				configProvider = null;
			}

			if (configProvider != null)
			{
				policy = new ClientPolicy(clientPolicyBase, configProvider);
				// The merge above built the registered seed provider and address translator. Carry
				// them into the base policy so later config merges reuse them instead of calling
				// their factories again.
				clientPolicyBase.AdoptRegisteredPlugins(policy);
				clientPolicy = policy;
				MergeDefaultPoliciesWithConfig();
			}

			clientVersion = Assembly.GetExecutingAssembly().GetName().Version.ToString();
			clientVersion ??= "development";

			cluster = new Cluster(this, policy, configPath, hosts);
			cluster.UpdateClusterConfig(true);
			cluster.StartTendThread(policy);
			(configProvider as YamlConfigProvider)?.LogInitialApplied();
		}

		/// <summary>
		/// Construct client without initialization.
		/// Should only be used by classes inheriting from this client.
		/// </summary>
		protected internal AerospikeClient(ClientPolicy policy)
		{
			if (policy != null)
			{
				clientPolicyBase = new ClientPolicy(policy);
				clientPolicy = policy;
				this.readPolicyDefault = policy.readPolicyDefault;
				this.writePolicyDefault = policy.writePolicyDefault;
				this.scanPolicyDefault = policy.scanPolicyDefault;
				this.queryPolicyDefault = policy.queryPolicyDefault;
				this.batchPolicyDefault = policy.batchPolicyDefault;
				this.batchParentPolicyWriteDefault = policy.batchParentPolicyWriteDefault;
				this.batchWritePolicyDefault = policy.batchWritePolicyDefault;
				this.batchDeletePolicyDefault = policy.batchDeletePolicyDefault;
				this.batchUDFPolicyDefault = policy.batchUDFPolicyDefault;
				this.txnVerifyPolicyDefault = policy.txnVerifyPolicyDefault;
				this.txnRollPolicyDefault = policy.txnRollPolicyDefault;
				this.infoPolicyDefault = policy.infoPolicyDefault;
				this.operatePolicyReadDefault = new WritePolicy(this.readPolicyDefault);
			}
			else
			{
				this.readPolicyDefault = new Policy();
				this.writePolicyDefault = new WritePolicy();
				this.scanPolicyDefault = new ScanPolicy();
				this.queryPolicyDefault = new QueryPolicy();
				this.batchPolicyDefault = new BatchPolicy();
				this.batchParentPolicyWriteDefault = BatchPolicy.WriteDefault();
				this.batchWritePolicyDefault = new BatchWritePolicy();
				this.batchDeletePolicyDefault = new BatchDeletePolicy();
				this.batchUDFPolicyDefault = new BatchUDFPolicy();
				this.txnVerifyPolicyDefault = new TxnVerifyPolicy();
				this.txnRollPolicyDefault = new TxnRollPolicy();
				this.infoPolicyDefault = new InfoPolicy();
			}
			this.operatePolicyReadDefault = new WritePolicy(this.readPolicyDefault);

			mergedReadPolicyDefault = this.readPolicyDefault;
			mergedWritePolicyDefault = this.writePolicyDefault;
			mergedScanPolicyDefault = this.scanPolicyDefault;
			mergedQueryPolicyDefault = this.queryPolicyDefault;
			mergedBatchPolicyDefault = this.batchPolicyDefault;
			mergedBatchParentPolicyWriteDefault = this.batchParentPolicyWriteDefault;
			mergedBatchWritePolicyDefault = this.batchWritePolicyDefault;
			mergedBatchDeletePolicyDefault = this.batchDeletePolicyDefault;
			mergedBatchUDFPolicyDefault = this.batchUDFPolicyDefault;
			mergedTxnVerifyPolicyDefault = this.txnVerifyPolicyDefault;
			mergedTxnRollPolicyDefault = this.txnRollPolicyDefault;
			mergedOperatePolicyReadDefault = this.operatePolicyReadDefault;
		}

		protected virtual internal ClientPolicy GetClientPolicy()
		{
			return clientPolicy;
		}

		//-------------------------------------------------------
		// Operations policies
		//-------------------------------------------------------

		/// <summary>
		/// Default read policy that is used when read command policy is null.
		/// Use when the policy will not be modified. Use <see cref="Policy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public Policy ReadPolicyDefault
		{
			get { return readPolicyDefault; }
			set { readPolicyDefault = value; }
		}

		/// <summary>
		/// Default write policy that is used when write command policy is null.
		/// Use when the policy will not be modified. Use <see cref="WritePolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public WritePolicy WritePolicyDefault
		{
			get { return writePolicyDefault; }
			set { writePolicyDefault = value; }
		}

		/// <summary>
		/// Default scan policy that is used when scan command policy is null.
		/// Use when the policy will not be modified. Use <see cref="ScanPolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public ScanPolicy ScanPolicyDefault
		{
			get { return scanPolicyDefault; }
			set { scanPolicyDefault = value; }
		}

		/// <summary>
		/// Default query policy that is used when query command policy is null.
		/// Use when the policy will not be modified. Use <see cref="QueryPolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public QueryPolicy QueryPolicyDefault
		{
			get { return queryPolicyDefault; }
			set { queryPolicyDefault = value; }
		}

		/// <summary>
		/// Default parent policy used in batch read commands. Parent policy fields
		/// include socketTimeout, totalTimeout, maxRetries, etc...
		/// Use when the policy will not be modified. Use <see cref="BatchPolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public BatchPolicy BatchPolicyDefault
		{
			get { return batchPolicyDefault; }
			set { batchPolicyDefault = value; }
		}

		/// <summary>
		/// Default parent policy used in batch write commands. Parent policy fields
		/// include socketTimeout, totalTimeout, maxRetries, etc...
		/// Use when the policy will not be modified. Use <see cref="BatchPolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public BatchPolicy BatchParentPolicyWriteDefault
		{
			get { return batchParentPolicyWriteDefault; }
			set { batchParentPolicyWriteDefault = value; }
		}

		/// <summary>
		/// Default write policy used in batch operate commands.
		/// Write policy fields include generation, expiration, durableDelete, etc...
		/// Use when the policy will not be modified. Use <see cref="BatchWritePolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public BatchWritePolicy BatchWritePolicyDefault
		{
			get { return batchWritePolicyDefault; }
			set { batchWritePolicyDefault = value; }
		}

		/// <summary>
		/// Default delete policy used in batch delete commands.
		/// Use when the policy will not be modified. Use <see cref="BatchDeletePolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public BatchDeletePolicy BatchDeletePolicyDefault
		{
			get { return batchDeletePolicyDefault; }
			set { batchDeletePolicyDefault = value; }
		}

		/// <summary>
		/// Default user defined function policy used in batch UDF excecute commands.
		/// Use when the policy will not be modified. Use <see cref="BatchUDFPolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.er modified.
		/// </summary>
		public BatchUDFPolicy BatchUDFPolicyDefault
		{
			get { return batchUDFPolicyDefault; }
			set { batchUDFPolicyDefault = value; }
		}

		/// <summary>
		/// Default info policy that is used when info command policy is null.
		/// Use when the policy will not be modified. Use <see cref="InfoPolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public InfoPolicy InfoPolicyDefault
		{
			get { return infoPolicyDefault; }
			set { infoPolicyDefault = value; }
		}

		/// <summary>
		/// Default transaction policy when verifying record versions in a batch on a commit.
		/// Use when the policy will not be modified. Use <see cref="TxnVerifyPolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public TxnVerifyPolicy TxnVerifyPolicyDefault
		{
			get { return txnVerifyPolicyDefault; }
			set { txnVerifyPolicyDefault = value; }
		}

		/// <summary>
		/// Default transaction policy when rolling the transaction records forward (commit)
		/// or back(abort) in a batch.
		/// Use when the policy will not be modified. Use <see cref="TxnRollPolicy.Clone()"/>
		/// when the policy will be modified for use in a specific command.
		/// </summary>
		public TxnRollPolicy TxnRollPolicyDefault
		{
			get { return txnRollPolicyDefault; }
			set { txnRollPolicyDefault = value; }
		}

		/// <summary>
		/// Merge the default policies with the config properties.  This should be done at init and every time
		/// the config is updated.
		/// </summary>
		public void MergeDefaultPoliciesWithConfig()
		{
			PublishMergedPolicies(CreateMergedPolicies(configProvider));
		}

		internal MergedPolicyBundle CreateMergedPolicies(IConfigProvider provider)
		{
			return new MergedPolicyBundle(this, provider);
		}

		internal void PublishMergedPolicies(MergedPolicyBundle bundle)
		{
			mergedReadPolicyDefault = bundle.Read;
			mergedWritePolicyDefault = bundle.Write;
			mergedScanPolicyDefault = bundle.Scan;
			mergedQueryPolicyDefault = bundle.Query;
			mergedBatchPolicyDefault = bundle.BatchRead;
			mergedBatchParentPolicyWriteDefault = bundle.BatchWriteParent;
			mergedBatchWritePolicyDefault = bundle.BatchWrite;
			mergedBatchDeletePolicyDefault = bundle.BatchDelete;
			mergedBatchUDFPolicyDefault = bundle.BatchUdf;
			mergedTxnVerifyPolicyDefault = bundle.TxnVerify;
			mergedTxnRollPolicyDefault = bundle.TxnRoll;
			mergedOperatePolicyReadDefault = bundle.OperateRead;
		}

		//-------------------------------------------------------
		// Cluster Connection Management
		//-------------------------------------------------------

		public bool Disposed { get; private set; }
		private void Dispose(bool disposing)
		{
			if (!Disposed)
			{
				if (disposing)
				{
					this.Close();
				}

				Disposed = true;
			}
		}

		/// <summary>
		/// Close all client connections to database server nodes.
		/// </summary>
		public void Dispose()
		{
			// Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
			Dispose(disposing: true);
			GC.SuppressFinalize(this);
		}

		/// <summary>
		/// Close all client connections to database server nodes.
		/// </summary>
		public void Close()
		{
			cluster.Close();
		}

		/// <summary>
		/// Return if we are ready to talk to the database server cluster.
		/// </summary>
		public bool Connected
		{
			get
			{
				return cluster.Connected;
			}
		}

		/// <summary>
		/// Cluster associated with this AerospikeClient instance.
		/// </summary>
		public Cluster Cluster
		{
			get
			{
				return cluster;
			}
		}

		/// <summary>
		/// Return array of active server nodes in the cluster.
		/// </summary>
		public Node[] Nodes
		{
			get
			{
				return cluster.Nodes;
			}
		}

		/// <summary>
		/// Enable extended periodic cluster and node latency metrics.
		/// When the client uses a config file that has a metrics section, the file owns the metrics
		/// state. metrics.enabled defaults to false, and this call is ignored with a warning. A
		/// section with the legacy enable key keeps its earlier rule: this call is refused when
		/// enable is false. Use <see cref="AddMetricsExporter"/> to register exporters in code
		/// when the file owns the state.
		/// </summary>
		public void EnableMetrics(MetricsPolicy metricsPolicy)
		{
			cluster.EnableMetrics(metricsPolicy);
		}

		/// <summary>
		/// Disable extended periodic cluster and node latency metrics.
		/// When the client uses a config file that has a metrics section, the file owns the metrics
		/// state. metrics.enabled defaults to false, and this call is ignored with a warning. A
		/// section with the legacy enable key keeps its earlier rule: this call is refused when
		/// enable is true.
		/// </summary>
		public void DisableMetrics()
		{
			cluster.DisableMetrics();
		}

		/// <summary>
		/// Register an application-owned metrics exporter on this client. The registration lasts
		/// until the client closes. It stays when metrics are disabled and enabled again, when
		/// <see cref="EnableMetrics"/> gets a new policy, and when the config file changes.
		/// </summary>
		/// <remarks>
		/// <para>
		/// Use this method when a config file with a <c>metrics</c> section owns the metrics state and
		/// <see cref="EnableMetrics"/> is ignored. It also works at any other time, with metrics on
		/// or off.
		/// </para>
		/// <para>
		/// A registered exporter is added after the exporters of <see cref="MetricsPolicy.AddExporter"/>.
		/// The <c>exporter</c> setting decides if it runs: omitted or <c>custom</c> runs it;
		/// <c>file</c> and <c>none</c> do not. When <c>exporter</c> is omitted, the built-in file
		/// writer also runs only if <c>report_dir</c> was set explicitly. So the first registered
		/// exporter replaces the default file writer of an omitted <c>exporter</c>.
		/// </para>
		/// <para>
		/// If metrics are on, the exporter gets its first export within one export interval after this
		/// call. Usually the other exporters keep their timing. When the call changes the delivery
		/// (for example, the first registered exporter replaces the default file writer), the export
		/// timer restarts. The exporter also gets the pending departed nodes that it has not exported
		/// yet. If metrics are off, the exporter starts with the next enable. A metrics policy that has
		/// a listener and no <c>exporter</c> setting runs the registered exporters, and the listener
		/// keeps receiving its calls.
		/// </para>
		/// <para>
		/// The same object is registered once. The client does not call <c>Close</c> or
		/// <c>Dispose</c> on the exporter. There is no method to remove an exporter in this release.
		/// After <c>Close</c> the call has no effect and logs a warning. The method is thread safe.
		/// It can wait for an export that runs now when the delivery changes. Do not call it from an
		/// exporter callback: it throws.
		/// </para>
		/// </remarks>
		/// <param name="exporter">exporter to register; must not be null</param>
		/// <exception cref="AerospikeException">if <paramref name="exporter"/> is null, or if the call
		/// comes from an exporter callback</exception>
		/// <exception cref="Exception">if the new delivery can not start, the exception of the failed
		/// step propagates unchanged and the registration is undone</exception>
		public void AddMetricsExporter(IMetricsExporter exporter)
		{
			cluster.AddMetricsExporter(exporter);
		}

		/// <summary>
		/// Return an immutable client metrics snapshot. The snapshot is available before metrics
		/// are enabled, while collection is active, and after collection is disabled.
		/// </summary>
		public MetricsSnapshot GetMetricsSnapshot()
		{
			return cluster.GetMetricsSnapshot();
		}

		/// <summary>
		/// Return operating cluster statistics snapshot.
		/// </summary>
		public ClusterStats GetClusterStats()
		{
			return cluster.GetStats();
		}

		//-------------------------------------------------------
		// Transaction
		//-------------------------------------------------------

		/// <summary>
		/// Attempt to commit the given transaction. First, the expected record versions are
		/// sent to the server nodes for verification. If all nodes return success, the transaction is
		/// committed. Otherwise, the transaction is aborted.
		/// <para>
		/// Requires server version 8.0+
		/// </para>
		/// </summary>
		/// <param name="txn">transaction</param>
		/// <returns>status of the commit on success</returns>
		/// <exception cref="AerospikeException.Commit">if verify commit fails</exception>
		public CommitStatus.CommitStatusType Commit(Txn txn)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnlyData,
					ApiExecutionMode.Blocking);
			TxnRoll tr = new(cluster, txn);

			try
			{
				switch (txn.State)
				{
					default:
					case Txn.TxnState.OPEN:
						tr.Verify(mergedTxnVerifyPolicyDefault, mergedTxnRollPolicyDefault);
						return tr.Commit(mergedTxnRollPolicyDefault);

					case Txn.TxnState.VERIFIED:
					case Txn.TxnState.COMMIT_FAILED:
						return tr.Commit(mergedTxnRollPolicyDefault);

					case Txn.TxnState.COMMITTED:
						return CommitStatus.CommitStatusType.ALREADY_COMMITTED;

					case Txn.TxnState.ABORTED:
						throw new AerospikeException(ResultCode.TXN_ALREADY_ABORTED, "Transaction already aborted");
				}
			}
			catch (AerospikeException.Commit ae)
			{
				txn.MarkCommitFailed(ae.InDoubt);
				throw;
			}
		}

		/// <summary>
		/// Abort and rollback the given transaction.
		/// <para>
		/// Requires server version 8.0+
		/// </para>
		/// </summary>
		/// <param name="txn">transaction</param>
		/// <returns>statis of the abort</returns>
		public AbortStatus.AbortStatusType Abort(Txn txn)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnlyData,
					ApiExecutionMode.Blocking);
			TxnRoll tr = new(cluster, txn);

			switch (txn.State)
			{
				default:
				case Txn.TxnState.OPEN:
				case Txn.TxnState.VERIFIED:
					return tr.Abort(mergedTxnRollPolicyDefault);

				case Txn.TxnState.COMMIT_FAILED:
					throw new AerospikeException(ResultCode.TXN_FAILED, "Transaction commit failed. Abort is not allowed.");

				case Txn.TxnState.COMMITTED:
					throw new AerospikeException(ResultCode.TXN_ALREADY_COMMITTED, "Transaction already committed");

				case Txn.TxnState.ABORTED:
					return AbortStatus.AbortStatusType.ALREADY_ABORTED;
			}
		}

		//-------------------------------------------------------
		// Write Record Operations
		//-------------------------------------------------------

		/// <summary>
		/// Write record bin(s).
		/// The policy specifies the command timeouts, record expiration and how the command is
		/// handled when the record already exists.
		/// By default, the record is created or updated and supplied bins are merged with existing
		/// bins. Set <see cref="WritePolicy.recordExistsAction"/> to
		/// <see cref="RecordExistsAction.CREATE_ONLY"/> to fail when the record already exists.
		/// </summary>
		/// <param name="policy">write configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <param name="bins">array of bin name/value pairs</param>
		/// <exception cref="AerospikeException">if write fails</exception>
		public void Put(WritePolicy policy, Key key, params Bin[] bins)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Write, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKey(cluster, policy, key);
			}

			WriteCommand command = new WriteCommand(cluster, policy, key, bins, Operation.Type.WRITE);
			command.Execute();
		}

		//-------------------------------------------------------
		// String Operations
		//-------------------------------------------------------

		/// <summary>
		/// Append bin string values to existing record bin values.
		/// The policy specifies the command timeout, record expiration and how the command is
		/// handled when the record already exists.
		/// <para>
		/// This legacy operation performs raw byte concatenation and is not Unicode-aware.
		/// Use <see cref="StringOperation.Append"/> for string bins. For blob bins, use
		/// <see cref="BitOperation.Insert"/> at a byte offset equal to the blob's current size.
		/// There is no end-of-blob sentinel, so appending requires knowing the current size.
		/// </para>
		/// </summary>
		/// <param name="policy">write configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <param name="bins">array of bin name/value pairs</param>
		/// <exception cref="AerospikeException">if append fails</exception>
		public void Append(WritePolicy policy, Key key, params Bin[] bins)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Write, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKey(cluster, policy, key);
			}

			WriteCommand command = new WriteCommand(cluster, policy, key, bins, Operation.Type.APPEND);
			command.Execute();
		}

		/// <summary>
		/// Prepend bin string values to existing record bin values.
		/// The policy specifies the command timeout, record expiration and how the command is
		/// handled when the record already exists.
		/// <para>
		/// This legacy operation performs raw byte concatenation and is not Unicode-aware.
		/// Use <see cref="StringOperation.Prepend"/> for string bins. For blob bins, use
		/// <see cref="BitOperation.Insert"/> at byte offset 0.
		/// </para>
		/// </summary>
		/// <param name="policy">write configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <param name="bins">array of bin name/value pairs </param>
		/// <exception cref="AerospikeException">if prepend fails</exception>
		public void Prepend(WritePolicy policy, Key key, params Bin[] bins)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Write, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKey(cluster, policy, key);
			}

			WriteCommand command = new WriteCommand(cluster, policy, key, bins, Operation.Type.PREPEND);
			command.Execute();
		}

		//-------------------------------------------------------
		// Arithmetic Operations
		//-------------------------------------------------------

		/// <summary>
		/// Add integer/double bin values to existing record bin values.
		/// The policy specifies the command timeout, record expiration and how the command is
		/// handled when the record already exists.
		/// </summary>
		/// <param name="policy">write configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <param name="bins">array of bin name/value pairs</param>
		/// <exception cref="AerospikeException">if add fails</exception>
		public void Add(WritePolicy policy, Key key, params Bin[] bins)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Write, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKey(cluster, policy, key);
			}

			WriteCommand command = new WriteCommand(cluster, policy, key, bins, Operation.Type.ADD);
			command.Execute();
		}

		//-------------------------------------------------------
		// Delete Operations
		//-------------------------------------------------------

		/// <summary>
		/// Delete record for specified key.
		/// Return whether record existed on server before deletion.
		/// The policy specifies the command timeout.
		/// </summary>
		/// <seealso cref="Delete(BatchPolicy, BatchDeletePolicy, Key[])"/>
		/// <param name="policy">delete configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <exception cref="AerospikeException">if delete fails</exception>
		public bool Delete(WritePolicy policy, Key key)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Write, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKey(cluster, policy, key);
			}

			DeleteCommand command = new DeleteCommand(cluster, policy, key);
			command.Execute();
			return command.Existed();
		}

		/// <summary>
		/// Delete records for specified keys. If a key is not found, the corresponding result
		/// <see cref="BatchRecord.resultCode"/> will be <see cref="ResultCode.KEY_NOT_FOUND_ERROR"/>.
		/// <para>
		/// Requires server version 6.0+
		/// </para>
		/// <para>
		/// Node sub-batches of size 1 automatically degrade to single-record commands; see
		/// <see cref="BatchPolicy"/>.
		/// </para>
		/// </summary>
		/// <seealso cref="Delete(WritePolicy, Key)"/>
		/// <param name="batchPolicy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="deletePolicy">delete configuration parameters, pass in null for defaults</param>
		/// <param name="keys">array of unique record identifiers</param>
		/// <exception cref="AerospikeException.BatchRecordArray">which contains results for keys that did complete</exception>
		public BatchResults Delete(BatchPolicy batchPolicy, BatchDeletePolicy deletePolicy, Key[] keys)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (keys.Length == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return new BatchResults([], true);
			}

			if (batchPolicy == null)
			{
				batchPolicy = mergedBatchParentPolicyWriteDefault;
			}
			else if (configProvider != null)
			{
				batchPolicy = BatchPolicy.MergeWrite(batchPolicy, configProvider);
			}

			if (deletePolicy == null)
			{
				deletePolicy = mergedBatchDeletePolicyDefault;
			}
			else if (configProvider != null)
			{
				deletePolicy = new BatchDeletePolicy(deletePolicy, configProvider);
			}

			if (batchPolicy.Txn != null)
			{
				TxnMonitor.AddKeys(cluster, batchPolicy, keys);
			}

			BatchAttr attr = new();
			attr.SetDelete(batchPolicy, deletePolicy);

			BatchRecord[] records = new BatchRecord[keys.Length];

			for (int i = 0; i < keys.Length; i++)
			{
				records[i] = new BatchRecord(keys[i], attr.hasWrite);
			}

			try
			{
				BatchStatus status = new BatchStatus(true);
				List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, batchPolicy, keys, records, attr.hasWrite, status);
				IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
				int count = 0;

				foreach (BatchNode bn in batchNodes)
				{
					if (bn.offsetsSize == 1)
					{
						int i = bn.offsets[0];
						commands[count++] = new BatchSingleDelete(
							cluster, batchPolicy, attr, records[i], status, bn.node);
					}
					else
					{
						commands[count++] = new BatchOperateArrayCommand(
							cluster, bn, batchPolicy, keys, null, records, attr, status);
					}
				}

				BatchExecutor.Execute(cluster, batchPolicy, commands, status);
				return new BatchResults(records, status.GetStatus());
			}
			catch (Exception e)
			{
				// Batch terminated on fatal error.
				throw new AerospikeException.BatchRecordArray(records, e);
			}
		}

		/// <summary>
		/// Remove records in specified namespace/set efficiently.  This method is many orders of magnitude 
		/// faster than deleting records one at a time.
		/// <para>
		/// See <a href="https://www.aerospike.com/docs/reference/info#truncate">https://www.aerospike.com/docs/reference/info#truncate</a>
		/// </para>
		/// <para>
		/// This asynchronous server call may return before the truncation is complete.  The user can still
		/// write new records after the server returns because new records will have last update times
		/// greater than the truncate cutoff (set at the time of truncate call).
		/// </para>
		/// </summary>
		/// <param name="policy">info command configuration parameters, pass in null for defaults</param>
		/// <param name="ns">required namespace</param>
		/// <param name="set">optional set name.  Pass in null to delete all sets in namespace.</param>
		/// <param name="beforeLastUpdate">
		/// optionally delete records before record last update time.
		/// If specified, value must be before the current time.
		/// Pass in null to delete all records in namespace/set regardless of last update time.
		/// </param>
		public void Truncate(InfoPolicy policy, string ns, string set, DateTime? beforeLastUpdate)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Background);
			policy ??= infoPolicyDefault;

			// Send truncate command to one node. That node will distribute the command to other nodes.
			Node node = cluster.GetRandomNode();

			StringBuilder sb = new StringBuilder(200);

			if (set != null)
			{
				sb.Append("truncate:namespace=");
				sb.Append(ns);
				sb.Append(";set=");
				sb.Append(set);
			}
			else
			{
				sb.Append("truncate-namespace:namespace=");
				sb.Append(ns);
			}

			if (beforeLastUpdate.HasValue)
			{
				sb.Append(";lut=");
				// Convert to nanoseconds since unix epoch.
				sb.Append(Util.NanosFromEpoch(beforeLastUpdate.Value));
			}

			string response = Info.Request(policy, node, sb.ToString());

			if (!response.Equals("ok", StringComparison.CurrentCultureIgnoreCase))
			{
				throw new AerospikeException("Truncate failed: " + response);
			}
		}

		//-------------------------------------------------------
		// Touch Operations
		//-------------------------------------------------------

		/// <summary>
		/// Reset record's time to expiration using the policy's expiration.
		/// If the record does not exist, it can't be created because the server deletes empty records.
		/// Throw an exception if the record does not exist.
		/// </summary>
		/// <param name="policy">write configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <exception cref="AerospikeException">if touch fails</exception>
		public void Touch(WritePolicy policy, Key key)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Write, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKey(cluster, policy, key);
			}

			TouchCommand command = new TouchCommand(cluster, policy, key);
			command.Execute();
		}

		/// <summary>
		/// Reset record's time to expiration using the policy's expiration.
		/// If the record does not exist, it can't be created because the server deletes empty records.
		/// Return true if the record exists and is touched.Return false if the record does not exist.
		/// </summary>
		/// <param name="policy">write configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <returns>true if record was touched, false otherwise</returns>
		/// <exception cref="AerospikeException">if touch fails</exception>
		public bool Touched(WritePolicy policy, Key key)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Write, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKey(cluster, policy, key);
			}

			TouchCommand command = new(cluster, policy, key, false);
			command.Execute();

			return command.Touched;
		}

		//-------------------------------------------------------
		// Existence-Check Operations
		//-------------------------------------------------------

		/// <summary>
		/// Determine if a record key exists.
		/// Return whether record exists or not.
		/// The policy can be used to specify timeouts.
		/// </summary>
		/// <seealso cref="Exists(BatchPolicy, Key[])"/>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public bool Exists(Policy policy, Key key)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Read, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedReadPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			policy.Txn?.PrepareRead(key.ns);

			ExistsCommand command = new ExistsCommand(cluster, policy, key);
			command.Execute();
			return command.Exists();
		}

		/// <summary>
		/// Check if multiple record keys exist in one batch call.
		/// The returned boolean array is in positional order with the original key array order.
		/// <para>
		/// Node sub-batches of size 1 automatically degrade to single-record commands; see
		/// <see cref="BatchPolicy"/>.
		/// </para>
		/// </summary>
		/// <seealso cref="Exists(Policy, Key)"/>
		/// <param name="policy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="keys">array of unique record identifiers</param>
		/// <exception cref="AerospikeException.BatchExists">which contains results for keys that did complete</exception>
		public bool[] Exists(BatchPolicy policy, Key[] keys)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (keys.Length == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return [];
			}

			if (policy == null)
			{
				policy = mergedBatchPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = BatchPolicy.MergeRead(policy, configProvider);
			}

			policy.Txn?.PrepareRead(keys);

			bool[] existsArray = new bool[keys.Length];

			try
			{
				BatchStatus status = new BatchStatus(false);

				if (policy.allowProleReads)
				{
					// Send all requests to a single random node.
					Node node = cluster.GetRandomNode();
					BatchNode batchNode = new BatchNode(node, keys);
					IBatchCommand command = new BatchExistsArrayCommand(
						cluster, batchNode, policy, keys, existsArray, status);
					BatchExecutor.Execute(cluster, command, status);
					return existsArray;
				}

				List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, policy, keys, null, false, status);
				IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
				int count = 0;

				foreach (BatchNode bn in batchNodes)
				{
					if (bn.offsetsSize == 1)
					{
						int i = bn.offsets[0];
						commands[count++] = new BatchSingleExists(
							cluster, policy, keys[i], existsArray, i, status, bn.node);
					}
					else
					{
						commands[count++] = new BatchExistsArrayCommand(
							cluster, bn, policy, keys, existsArray, status);
					}
				}
				BatchExecutor.Execute(cluster, policy, commands, status);
				return existsArray;
			}
			catch (Exception e)
			{
				throw new AerospikeException.BatchExists(existsArray, e);
			}
		}

		//-------------------------------------------------------
		// Read Record Operations
		//-------------------------------------------------------

		/// <summary>
		/// Read entire record for specified key.
		/// If found, return record instance.  If not found, return null.
		/// The policy can be used to specify timeouts.
		/// </summary>
		/// <seealso cref="Get(BatchPolicy, Key[])"/>
		/// <param name="policy">generic configuration parameters, pass in null for defaults </param>
		/// <param name="key">unique record identifier</param>
		/// <exception cref="AerospikeException">if read fails</exception>
		public Record Get(Policy policy, Key key)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Read, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedReadPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			policy.Txn?.PrepareRead(key.ns);

			ReadCommand command = new ReadCommand(cluster, policy, key);
			command.Execute();
			return command.Record;
		}

		/// <summary>
		/// Read record header and bins for specified key.
		/// If found, return record instance.  If not found, return null.
		/// The policy can be used to specify timeouts.
		/// </summary>
		/// <seealso cref="Get(BatchPolicy, Key[], string[])"/>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <param name="binNames">bins to retrieve</param>
		/// <exception cref="AerospikeException">if read fails</exception>
		public Record Get(Policy policy, Key key, params string[] binNames)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Read, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedReadPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			policy.Txn?.PrepareRead(key.ns);

			ReadCommand command = new ReadCommand(cluster, policy, key, binNames);
			command.Execute();
			return command.Record;
		}

		/// <summary>
		/// Read record generation and expiration only for specified key.  Bins are not read.
		/// If found, return record instance.  If not found, return null.
		/// The policy can be used to specify timeouts.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <exception cref="AerospikeException">if read fails</exception>
		public Record GetHeader(Policy policy, Key key)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Read, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedReadPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			policy.Txn?.PrepareRead(key.ns);

			ReadHeaderCommand command = new ReadHeaderCommand(cluster, policy, key);
			command.Execute();
			return command.Record;
		}

		//-------------------------------------------------------
		// Batch Read Operations
		//-------------------------------------------------------

		/// <summary>
		/// Read multiple records for specified batch keys in one batch call.
		/// This method allows different namespaces/bins to be requested for each key in the batch.
		/// The returned records are located in the same list.
		/// If the BatchRead key field is not found, the corresponding record field will be null.
		/// <para>
		/// Node sub-batches of size 1 automatically degrade to single-record commands; see
		/// <see cref="BatchPolicy"/>.
		/// </para>
		/// </summary>
		/// <seealso cref="Get(Policy, Key)"/>
		/// <param name="policy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="records">list of unique record identifiers and the bins to retrieve.
		/// The returned records are located in the same list.</param>
		/// <returns>true if all batch key requests succeeded</returns>
		/// <exception cref="AerospikeException">if read fails</exception>
		public bool Get(BatchPolicy policy, List<BatchRead> records)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (records.Count == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return true;
			}

			if (policy == null)
			{
				policy = mergedBatchPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = BatchPolicy.MergeRead(policy, configProvider);
			}

			policy.Txn?.PrepareRead(records);

			BatchStatus status = new BatchStatus(true);
			List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, policy, records, status);
			IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
			int count = 0;

			foreach (BatchNode bn in batchNodes)
			{
				if (bn.offsetsSize == 1)
				{
					int i = bn.offsets[0];
					commands[count++] = new BatchSingleReadRecord(cluster, policy, records[i], status, bn.node);
				}
				else
				{
					commands[count++] = new BatchReadListCommand(cluster, bn, policy, records, status);
				}
			}
			BatchExecutor.Execute(cluster, policy, commands, status);
			return status.GetStatus();
		}

		/// <summary>
		/// Read multiple records for specified keys in one batch call.
		/// The returned records are in positional order with the original key array order.
		/// If a key is not found, the positional record will be null.
		/// <para>
		/// Node sub-batches of size 1 automatically degrade to single-record commands; see
		/// <see cref="BatchPolicy"/>.
		/// </para>
		/// </summary>
		/// <seealso cref="Get(Policy, Key)"/>
		/// <param name="policy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="keys">array of unique record identifiers</param>
		/// <exception cref="AerospikeException.BatchRecords">which contains results for keys that did complete</exception>
		public Record[] Get(BatchPolicy policy, Key[] keys)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (keys.Length == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return [];
			}

			if (policy == null)
			{
				policy = mergedBatchPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = BatchPolicy.MergeRead(policy, configProvider);
			}

			policy.Txn?.PrepareRead(keys);

			Record[] records = new Record[keys.Length];

			try
			{
				BatchStatus status = new BatchStatus(false);

				if (policy.allowProleReads)
				{
					// Send all requests to a single random node.
					Node node = cluster.GetRandomNode();
					BatchNode batchNode = new BatchNode(node, keys);
					IBatchCommand command = new BatchGetArrayCommand(
						cluster, batchNode, policy, keys, null, null, records,
						Command.INFO1_READ | Command.INFO1_GET_ALL, false, status);
					BatchExecutor.Execute(cluster, command, status);
					return records;
				}

				List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, policy, keys, null, false, status);
				IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
				int count = 0;

				foreach (BatchNode bn in batchNodes)
				{
					if (bn.offsetsSize == 1)
					{
						int i = bn.offsets[0];
						commands[count++] = new BatchSingleRead(
							cluster, policy, keys[i], null, records, i, status, bn.node, false);
					}
					else
					{
						commands[count++] = new BatchGetArrayCommand(
							cluster, bn, policy, keys, null, null, records, Command.INFO1_READ | Command.INFO1_GET_ALL,
							false, status);
					}
				}
				BatchExecutor.Execute(cluster, policy, commands, status);
				return records;
			}
			catch (Exception e)
			{
				throw new AerospikeException.BatchRecords(records, e);
			}
		}

		/// <summary>
		/// Read multiple record headers and bins for specified keys in one batch call.
		/// The returned records are in positional order with the original key array order.
		/// If a key is not found, the positional record will be null.
		/// <para>
		/// Node sub-batches of size 1 automatically degrade to single-record commands; see
		/// <see cref="BatchPolicy"/>.
		/// </para>
		/// </summary>
		/// <seealso cref="Get(Policy, Key, string[])"/>
		/// <param name="policy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="keys">array of unique record identifiers</param>
		/// <param name="binNames">array of bins to retrieve</param>
		/// <exception cref="AerospikeException.BatchRecords">which contains results for keys that did complete</exception>
		public Record[] Get(BatchPolicy policy, Key[] keys, params string[] binNames)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (keys.Length == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return [];
			}

			if (policy == null)
			{
				policy = mergedBatchPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = BatchPolicy.MergeRead(policy, configProvider);
			}

			policy.Txn?.PrepareRead(keys);

			Record[] records = new Record[keys.Length];

			int readAttr = (binNames == null || binNames.Length == 0) ?
				Command.INFO1_READ | Command.INFO1_GET_ALL : Command.INFO1_READ;

			try
			{
				BatchStatus status = new BatchStatus(false);

				if (policy.allowProleReads)
				{
					// Send all requests to a single random node.
					Node node = cluster.GetRandomNode();
					BatchNode batchNode = new BatchNode(node, keys);
					IBatchCommand command = new BatchGetArrayCommand(
						cluster, batchNode, policy, keys, binNames, null, records, readAttr, false, status);
					BatchExecutor.Execute(cluster, command, status);
					return records;
				}

				List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, policy, keys, null, false, status);
				IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
				int count = 0;

				foreach (BatchNode bn in batchNodes)
				{
					if (bn.offsetsSize == 1)
					{
						int i = bn.offsets[0];
						commands[count++] = new BatchSingleRead(
							cluster, policy, keys[i], binNames, records, i, status, bn.node, false);
					}
					else
					{
						commands[count++] = new BatchGetArrayCommand(
							cluster, bn, policy, keys, binNames, null, records, readAttr, false, status);
					}
				}
				BatchExecutor.Execute(cluster, policy, commands, status);
				return records;
			}
			catch (Exception e)
			{
				throw new AerospikeException.BatchRecords(records, e);
			}
		}

		/// <summary>
		/// Read multiple records for specified keys using read operations in one batch call.
		/// The returned records are in positional order with the original key array order.
		/// If a key is not found, the positional record will be null.
		/// <para>
		/// Node sub-batches of size 1 automatically degrade to single-record commands; see
		/// <see cref="BatchPolicy"/>.
		/// </para>
		/// </summary>
		/// <seealso cref="Operate(WritePolicy, Key, Operation[])"/>
		/// <param name="policy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="keys">array of unique record identifiers</param>
		/// <param name="ops">array of read operations on record</param>
		/// <exception cref="AerospikeException.BatchRecords">which contains results for keys that did complete</exception>
		public Record[] Get(BatchPolicy policy, Key[] keys, params Operation[] ops)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (keys.Length == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return new Record[0];
			}

			if (policy == null)
			{
				policy = mergedBatchPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = BatchPolicy.MergeRead(policy, configProvider);
			}

			policy.Txn?.PrepareRead(keys);

			Record[] records = new Record[keys.Length];

			try
			{
				BatchStatus status = new BatchStatus(false);

				if (policy.allowProleReads)
				{
					// Send all requests to a single random node.
					Node node = cluster.GetRandomNode();
					BatchNode batchNode = new BatchNode(node, keys);
					IBatchCommand command = new BatchGetArrayCommand(
						cluster, batchNode, policy, keys, null, ops, records, Command.INFO1_READ, true, status);
					BatchExecutor.Execute(cluster, command, status);
					return records;
				}

				List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, policy, keys, null, false, status);
				IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
				int count = 0;

				foreach (BatchNode bn in batchNodes)
				{
					if (bn.offsetsSize == 1)
					{
						int i = bn.offsets[0];
						commands[count++] = new BatchSingleOperateRead(
							cluster, policy, keys[i], ops, records, i, status, bn.node);
					}
					else
					{
						commands[count++] = new BatchGetArrayCommand(
							cluster, bn, policy, keys, null, ops, records, Command.INFO1_READ, true, status);
					}
				}
				BatchExecutor.Execute(cluster, policy, commands, status);
				return records;
			}
			catch (Exception e)
			{
				throw new AerospikeException.BatchRecords(records, e);
			}
		}

		/// <summary>
		/// Read multiple record header data for specified keys in one batch call.
		/// The returned records are in positional order with the original key array order.
		/// If a key is not found, the positional record will be null.
		/// </summary>
		/// <param name="policy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="keys">array of unique record identifiers</param>
		/// <exception cref="AerospikeException.BatchRecords">which contains results for keys that did complete</exception>
		public Record[] GetHeader(BatchPolicy policy, Key[] keys)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (keys.Length == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return [];
			}

			if (policy == null)
			{
				policy = mergedBatchPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = BatchPolicy.MergeRead(policy, configProvider);
			}

			policy.Txn?.PrepareRead(keys);

			Record[] records = new Record[keys.Length];

			try
			{
				BatchStatus status = new BatchStatus(false);

				if (policy.allowProleReads)
				{
					// Send all requests to a single random node.
					Node node = cluster.GetRandomNode();
					BatchNode batchNode = new BatchNode(node, keys);
					IBatchCommand command = new BatchGetArrayCommand(
						cluster, batchNode, policy, keys, null, null, records,
						Command.INFO1_READ | Command.INFO1_NOBINDATA, false, status);
					BatchExecutor.Execute(cluster, command, status);
					return records;
				}

				List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, policy, keys, null, false, status);
				IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
				int count = 0;

				foreach (BatchNode bn in batchNodes)
				{
					if (bn.offsetsSize == 1)
					{
						int i = bn.offsets[0];
						commands[count++] = new BatchSingleReadHeader(
							cluster, policy, keys[i], records, i, status, bn.node);
					}
					else
					{
						commands[count++] = new BatchGetArrayCommand(cluster, bn, policy, keys, null, null, records,
							Command.INFO1_READ | Command.INFO1_NOBINDATA, false, status);
					}
				}
				BatchExecutor.Execute(cluster, policy, commands, status);
				return records;
			}
			catch (Exception e)
			{
				throw new AerospikeException.BatchRecords(records, e);
			}
		}

		//-------------------------------------------------------
		// Join methods
		//-------------------------------------------------------

		/// <summary>
		/// Read specified bins in left record and then join with right records.  Each join bin name
		/// (Join.leftKeysBinName) must exist in the left record.  The join bin must contain a list of 
		/// keys. Those key are used to retrieve other records using a separate batch get.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique main record identifier</param>
		/// <param name="binNames">array of bins to retrieve</param>
		/// <param name="joins">array of join definitions</param>
		/// <exception cref="AerospikeException">if main read or join reads fail</exception>
		public Record Join(BatchPolicy policy, Key key, string[] binNames, params Join[] joins)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Batch,
					ApiExecutionMode.Blocking);
			using ApiMetricsCall delegation = cluster.BeginApiMetricsDelegation();
			string[] names = new string[binNames.Length + joins.Length];
			int count = 0;

			foreach (string binName in binNames)
			{
				names[count++] = binName;
			}

			foreach (Join join in joins)
			{
				names[count++] = join.leftKeysBinName;
			}
			Record record = Get(policy, key, names);
			JoinRecords(policy, record, joins);
			return record;
		}

		/// <summary>
		/// Read all bins in left record and then join with right records.  Each join bin name
		/// (Join.binNameKeys) must exist in the left record.  The join bin must contain a list of 
		/// keys. Those key are used to retrieve other records using a separate batch get.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique main record identifier</param>
		/// <param name="joins">array of join definitions</param>
		/// <exception cref="AerospikeException">if main read or join reads fail</exception>
		public Record Join(BatchPolicy policy, Key key, params Join[] joins)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Batch,
					ApiExecutionMode.Blocking);
			using ApiMetricsCall delegation = cluster.BeginApiMetricsDelegation();
			Record record = Get(policy, key);
			JoinRecords(policy, record, joins);
			return record;
		}

		//-------------------------------------------------------
		// Generic Database Operations
		//-------------------------------------------------------

		/// <summary>
		/// Perform multiple read/write operations on a single key in one batch call.
		/// An example would be to add an integer value to an existing record and then
		/// read the result, all in one database call.
		/// <para>
		/// The server executes operations in the same order as the operations array.
		/// Both scalar bin operations (Operation) and CDT bin operations (ListOperation,
		/// MapOperation) can be performed in same call.
		/// </para>
		/// </summary>
		/// <seealso cref="Operate(BatchPolicy, List{BatchRecord})"/>
		/// <seealso cref="Operate(BatchPolicy, BatchWritePolicy, Key[], Operation[])"/>
		/// <param name="policy">write configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <param name="operations">database operations to perform</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public Record Operate(WritePolicy policy, Key key, params Operation[] operations)
		{
			Latency.LatencyType latencyType = Latency.LatencyType.READ;

			if (operations != null)
			{
				foreach (Operation operation in operations)
				{
					if (operation != null && Operation.IsWrite(operation.type))
					{
						latencyType = Latency.LatencyType.WRITE;
						break;
					}
				}
			}
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				latencyType == Latency.LatencyType.WRITE ? MetricsOperation.Write : MetricsOperation.Read, ApiExecutionMode.Blocking);
			OperateArgs args = new OperateArgs(policy, mergedWritePolicyDefault, mergedOperatePolicyReadDefault, operations);
			policy = args.writePolicy;
			if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (args.hasWrite)
			{
				if (policy.Txn != null)
				{
					TxnMonitor.AddKey(cluster, policy, key);
				}

				OperateCommandWrite command = new(cluster, key, args);
				command.Execute();
				return command.Record;
			}
			else
			{
				if (policy?.Txn != null)
				{
					policy.Txn.PrepareRead(key.ns);
				}

				OperateCommandRead command = new(cluster, key, args);
				command.Execute();
				return command.Record;
			}
		}

		//-------------------------------------------------------
		// Batch Read/Write Operations
		//-------------------------------------------------------

		/// <summary>
		/// Read/Write multiple records for specified batch keys in one batch call.
		/// This method allows different namespaces/bins for each key in the batch.
		/// The returned records are located in the same list.
		/// <para>
		/// <see cref="BatchRecord"/> can be <see cref="BatchRead"/>, <see cref="BatchWrite"/>, <see cref="BatchDelete"/> or
		/// <see cref="BatchUDF"/>.
		/// </para>
		/// Key-specific failures are stored in each record's <see cref="BatchRecord.resultCode"/>
		/// and cause a false return value. Command or node failures can throw an exception.
		/// <para>
		/// Requires server version 6.0+
		/// </para>
		/// <para>
		/// Node sub-batches of size 1 automatically degrade to single-record commands; see
		/// <see cref="BatchPolicy"/>.
		/// </para>
		/// </summary>
		/// <seealso cref="Operate(WritePolicy, Key, Operation[])"/>
		/// <param name="policy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="records">list of unique record identifiers and read/write operations</param>
		/// <returns>true only if every batch sub-command succeeded</returns>
		/// <exception cref="AerospikeException">if command fails</exception>
		public bool Operate(BatchPolicy policy, List<BatchRecord> records)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (records.Count == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return true;
			}

			bool hasWrite = false;

			foreach (BatchRecord record in records)
			{
				if (record.hasWrite)
				{
					hasWrite = true;
					break;
				}
			}

			if (policy == null)
			{
				policy = hasWrite ? mergedBatchParentPolicyWriteDefault : mergedBatchPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = hasWrite ?
					BatchPolicy.MergeWrite(policy, configProvider) :
					BatchPolicy.MergeRead(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKeys(cluster, policy, records);
			}

			BatchStatus status = new BatchStatus(true);
			List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, policy, records, status);
			IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];

			BatchPolicy origBatchPolicy = new BatchPolicy(policy);
			int count = 0;

			foreach (BatchNode bn in batchNodes)
			{
				if (bn.offsetsSize == 1)
				{
					int i = bn.offsets[0];
					BatchRecord record = records[i];
					policy = origBatchPolicy;

					switch (record.GetBatchType())
					{
						case BatchRecord.Type.BATCH_READ:
							{
								BatchRead br = (BatchRead)record;
								commands[count++] = new BatchSingleReadRecord(cluster, policy, br, status, bn.node);
								break;
							}
						case BatchRecord.Type.BATCH_WRITE:
							{
								BatchWrite bw = (BatchWrite)record;
								BatchAttr attr = new();
								BatchWritePolicy bwp;
								if (bw.policy == null)
								{
									bwp = mergedBatchWritePolicyDefault;
								}
								else if (configProvider != null)
								{
									bwp = new BatchWritePolicy(bw.policy, configProvider);
								}
								else
								{
									bwp = bw.policy;
								}
								attr.SetWrite(policy, bwp);
								attr.AdjustWrite(bw.ops);
								attr.SetOpSize(bw.ops);
								commands[count++] = new BatchSingleOperateBatchRecord(
									cluster, policy, bw.ops, attr, record, status, bn.node);
								break;
							}
						case BatchRecord.Type.BATCH_UDF:
							{
								BatchUDF bu = (BatchUDF)record;
								BatchAttr attr = new();
								BatchUDFPolicy bup;
								if (bu.policy == null)
								{
									bup = this.mergedBatchUDFPolicyDefault;
								}
								else if (configProvider != null)
								{
									bup = new BatchUDFPolicy(bu.policy, configProvider);
								}
								else
								{
									bup = bu.policy;
								}
								attr.SetUDF(policy, bup);
								commands[count++] = new BatchSingleUDF(
									cluster, policy, bu.packageName, bu.functionName, bu.functionArgs, attr, record,
									status, bn.node);
								break;
							}
						case BatchRecord.Type.BATCH_DELETE:
							{
								BatchDelete bd = (BatchDelete)record;
								BatchAttr attr = new();
								BatchDeletePolicy bdp;
								if (bd.policy == null)
								{
									bdp = this.mergedBatchDeletePolicyDefault;
								}
								else if (configProvider != null)
								{
									bdp = new BatchDeletePolicy(bd.policy, configProvider);
								}
								else
								{
									bdp = bd.policy;
								}
								attr.SetDelete(policy, bdp);
								commands[count++] = new BatchSingleDelete(
									cluster, policy, attr, record, status, bn.node);
								break;
							}
						default:
							{
								throw new AerospikeException("Invalid batch type: " + record.GetBatchType());
							}
					}
				}
				else
				{
					commands[count++] = new BatchOperateListCommand(cluster, bn, policy, records, status, configProvider);
				}
			}
			BatchExecutor.Execute(cluster, policy, commands, status);
			return status.GetStatus();
		}

		/// <summary>
		/// Perform read/write operations on multiple keys. If a key is not found, the corresponding result
		/// <see cref="BatchRecord.resultCode"/> will be <see cref="ResultCode.KEY_NOT_FOUND_ERROR"/>.
		/// Inspect <see cref="BatchResults.status"/> and every returned record because key-specific
		/// failures do not necessarily abort other keys.
		/// <para>
		/// Requires server version 6.0+
		/// </para>
		/// <para>
		/// Node sub-batches of size 1 automatically degrade to single-record commands; see
		/// <see cref="BatchPolicy"/>.
		/// </para>
		/// </summary>
		/// <seealso cref="Operate(WritePolicy, Key, Operation[])"/>
		/// <param name="batchPolicy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="writePolicy">write configuration parameters, pass in null for defaults</param>
		/// <param name="keys">array of unique record identifiers</param>
		/// <param name="ops">
		/// read/write operations to perform. <see cref="Operation.Get()"/> is not allowed because it returns a
		/// variable number of bins and makes it difficult (sometimes impossible) to lineup operations with 
		/// results. Instead, use <see cref="Operation.Get(string)"/> for each bin name.
		/// </param>
		/// <exception cref="AerospikeException.BatchRecordArray">which contains results for keys that did complete</exception>
		public BatchResults Operate(BatchPolicy batchPolicy, BatchWritePolicy writePolicy, Key[] keys, params Operation[] ops)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (keys.Length == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return new BatchResults(new BatchRecord[0], true);
			}

			bool hasWrite = HasWrite(ops);

			if (batchPolicy == null)
			{
				batchPolicy = hasWrite ?
					mergedBatchParentPolicyWriteDefault : mergedBatchPolicyDefault;
			}
			else if (configProvider != null)
			{
				batchPolicy = hasWrite ?
					BatchPolicy.MergeWrite(batchPolicy, configProvider) :
					BatchPolicy.MergeRead(batchPolicy, configProvider);
			}

			if (writePolicy == null)
			{
				writePolicy = mergedBatchWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				writePolicy = new BatchWritePolicy(writePolicy, configProvider);
			}

			if (batchPolicy.Txn != null)
			{
				TxnMonitor.AddKeys(cluster, batchPolicy, keys);
			}

			BatchAttr attr = new(batchPolicy, writePolicy, ops);
			BatchRecord[] records = new BatchRecord[keys.Length];

			for (int i = 0; i < keys.Length; i++)
			{
				records[i] = new BatchRecord(keys[i], attr.hasWrite);
			}

			try
			{
				BatchStatus status = new BatchStatus(true);
				List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, batchPolicy, keys, records, attr.hasWrite, status);
				IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
				int count = 0;
				bool opSizeSet = false;

				foreach (BatchNode bn in batchNodes)
				{
					if (bn.offsetsSize == 1)
					{
						if (!opSizeSet)
						{
							attr.SetOpSize(ops);
							opSizeSet = true;
						}

						int i = bn.offsets[0];
						commands[count++] = new BatchSingleOperateBatchRecord(
							cluster, batchPolicy, ops, attr, records[i], status, bn.node);
					}
					else
					{
						commands[count++] = new BatchOperateArrayCommand(
							cluster, bn, batchPolicy, keys, ops, records, attr, status);
					}
				}

				BatchExecutor.Execute(cluster, batchPolicy, commands, status);
				return new BatchResults(records, status.GetStatus());
			}
			catch (Exception e)
			{
				throw new AerospikeException.BatchRecordArray(records, e);
			}
		}

		//-------------------------------------------------------
		// Scan Operations
		//-------------------------------------------------------

		/// <summary>
		/// Read all records in specified namespace and set.  If the policy's 
		/// concurrentNodes is specified, each server node will be read in
		/// parallel.  Otherwise, server nodes are read in series.
		/// <para>
		/// This call will block until the scan is complete - callbacks are made
		/// within the scope of this call.
		/// </para>
		/// </summary>
		/// <param name="policy">scan configuration parameters, pass in null for defaults</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">optional set name - equivalent to database table</param>
		/// <param name="callback">read callback method - called with record data</param>
		/// <param name="binNames">
		/// optional bin to retrieve. All bins will be returned if not specified.
		/// </param>
		/// <exception cref="AerospikeException">if scan fails</exception>
		public void ScanAll(ScanPolicy policy, string ns, string setName, ScanCallback callback, params string[] binNames)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedScanPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new ScanPolicy(policy, configProvider);
			}

			Node[] nodes = cluster.ValidateNodes();
			PartitionTracker tracker = new PartitionTracker(policy, nodes);
			ScanExecutor.ScanPartitions(cluster, policy, ns, setName, binNames, callback, tracker);
		}

		/// <summary>
		/// Read all records in specified namespace and set for one node only.
		/// The node is specified by name.
		/// <para>
		/// This call will block until the scan is complete - callbacks are made
		/// within the scope of this call.
		/// </para>
		/// </summary>
		/// <param name="policy">scan configuration parameters, pass in null for defaults</param>
		/// <param name="nodeName">server node name</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">optional set name - equivalent to database table</param>
		/// <param name="callback">read callback method - called with record data</param>
		/// <param name="binNames">
		/// optional bin to retrieve. All bins will be returned if not specified.
		/// </param>
		/// <exception cref="AerospikeException">if scan fails</exception>
		public void ScanNode(ScanPolicy policy, string nodeName, string ns, string setName, ScanCallback callback, params string[] binNames)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			using ApiMetricsCall delegation = cluster.BeginApiMetricsDelegation();
			Node node = cluster.GetNode(nodeName);
			ScanNode(policy, node, ns, setName, callback, binNames);
		}

		/// <summary>
		/// Read all records in specified namespace and set for one node only.
		/// <para>
		/// This call will block until the scan is complete - callbacks are made
		/// within the scope of this call.
		/// </para>
		/// </summary>
		/// <param name="policy">scan configuration parameters, pass in null for defaults</param>
		/// <param name="node">server node</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">optional set name - equivalent to database table</param>
		/// <param name="callback">read callback method - called with record data</param>
		/// <param name="binNames">
		/// optional bin to retrieve. All bins will be returned if not specified.
		/// </param>
		/// <exception cref="AerospikeException">if scan fails</exception>
		public void ScanNode(ScanPolicy policy, Node node, string ns, string setName, ScanCallback callback, params string[] binNames)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedScanPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new ScanPolicy(policy, configProvider);
			}

			PartitionTracker tracker = new PartitionTracker(policy, node);
			ScanExecutor.ScanPartitions(cluster, policy, ns, setName, binNames, callback, tracker);
		}

		/// <summary>
		/// Read records in specified namespace, set and partition filter.
		/// <para>
		/// This call will block until the scan is complete - callbacks are made
		/// within the scope of this call.
		/// </para>
		/// </summary>
		/// <param name="policy">scan configuration parameters, pass in null for defaults</param>
		/// <param name="partitionFilter">filter on a subset of data partitions</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">optional set name - equivalent to database table</param>
		/// <param name="callback">read callback method - called with record data</param>
		/// <param name="binNames">optional bin to retrieve. All bins will be returned if not specified.</param>
		/// <exception cref="AerospikeException">if scan fails</exception>
		public void ScanPartitions(ScanPolicy policy, PartitionFilter partitionFilter, string ns, string setName, ScanCallback callback, params string[] binNames)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedScanPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new ScanPolicy(policy, configProvider);
			}

			Node[] nodes = cluster.ValidateNodes();
			PartitionTracker tracker = new PartitionTracker(policy, nodes, partitionFilter);
			ScanExecutor.ScanPartitions(cluster, policy, ns, setName, binNames, callback, tracker);
		}

		//---------------------------------------------------------------
		// User defined functions
		//---------------------------------------------------------------

		/// <summary>
		/// Register package located in a file containing user defined functions with server.
		/// This asynchronous server call will return before command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// RegisterTask instance.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="clientPath">path of client file containing user defined functions, relative to current directory</param>
		/// <param name="serverPath">path to store user defined functions on the server, relative to configured script directory.</param>
		/// <param name="language">language of user defined functions</param>
		/// <exception cref="AerospikeException">if register fails</exception>
		public RegisterTask Register(Policy policy, string clientPath, string serverPath, Language language)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Background);

			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			string content = Util.ReadFileEncodeBase64(clientPath);
			return RegisterCommand.Register(cluster, policy, content, serverPath, language);
		}

		/// <summary>
		/// Register package located in a resource containing user defined functions with server.
		/// This asynchronous server call will return before command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// RegisterTask instance.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="resourceAssembly">assembly where resource is located.  Current assembly can be obtained by: Assembly.GetExecutingAssembly()</param>
		/// <param name="resourcePath">namespace path where Lua resource is located.  Example: Aerospike.Client.Resources.mypackage.lua</param>
		/// <param name="serverPath">path to store user defined functions on the server, relative to configured script directory.</param>
		/// <param name="language">language of user defined functions</param>
		/// <exception cref="AerospikeException">if register fails</exception>
		public RegisterTask Register(Policy policy, Assembly resourceAssembly, string resourcePath, string serverPath, Language language)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Background);

			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			string content;
			using (Stream stream = resourceAssembly.GetManifestResourceStream(resourcePath))
			{
				byte[] bytes = new byte[stream.Length];
				stream.Read(bytes, 0, bytes.Length);
				content = Convert.ToBase64String(bytes);
			}
			return RegisterCommand.Register(cluster, policy, content, serverPath, language);
		}

		/// <summary>
		/// Register UDF functions located in a code string with server. Example:
		/// <code>
		/// String code = @"
		/// local function reducer(val1,val2)
		///	  return val1 + val2
		/// end
		///
		/// function sum_single_bin(stream,name)
		///   local function mapper(rec)
		///     return rec[name]
		///   end
		///   return stream : map(mapper) : reduce(reducer)
		/// end
		///";
		///
		///	client.RegisterUdfString(null, code, "mysum.lua", Language.LUA);
		/// </code>
		/// <para>
		/// This asynchronous server call will return before command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// RegisterTask instance.
		/// </para>
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="code">code string containing user defined functions</param>
		/// <param name="serverPath">path to store user defined functions on the server, relative to configured script directory.</param>
		/// <param name="language">language of user defined functions</param>
		/// <exception cref="AerospikeException">if register fails</exception>
		public RegisterTask RegisterUdfString(Policy policy, string code, string serverPath, Language language)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Background);

			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			byte[] bytes = ByteUtil.StringToUtf8(code);
			string content = Convert.ToBase64String(bytes);
			return RegisterCommand.Register(cluster, policy, content, serverPath, language);
		}

		/// <summary>
		/// Remove user defined function from server nodes.
		/// </summary>
		/// <param name="policy">info configuration parameters, pass in null for defaults</param>
		/// <param name="serverPath">location of UDF on server nodes.  Example: mylua.lua </param>
		/// <exception cref="AerospikeException">if remove fails</exception>
		public void RemoveUdf(InfoPolicy policy, string serverPath)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			policy ??= infoPolicyDefault;

			// Send UDF command to one node. That node will distribute the UDF command to other nodes.
			string command = "udf-remove:filename=" + serverPath;
			Node node = cluster.GetRandomNode();
			string response = Info.Request(policy, node, command);

			if (response.Equals("ok", StringComparison.CurrentCultureIgnoreCase))
			{
				return;
			}

			if (response.StartsWith("error=file_not_found"))
			{
				// UDF has already been removed.
				return;
			}
			throw new AerospikeException("Remove UDF failed: " + response);
		}

		/// <summary>
		/// Execute user defined function on server and return results.
		/// The function operates on a single record.
		/// The package name is used to locate the udf file location:
		/// <para>
		/// udf file = &lt;server udf dir&gt;/&lt;package name&gt;.lua
		/// </para>
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="key">unique record identifier</param>
		/// <param name="packageName">server package name where user defined function resides</param>
		/// <param name="functionName">user defined function</param>
		/// <param name="args">arguments passed in to user defined function</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public object Execute(WritePolicy policy, Key key, string packageName, string functionName, params Value[] args)
		{
			using ApiMetricsCall metrics = cluster.BeginApiMetrics(
				MetricsOperation.Write, ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			if (policy.Txn != null)
			{
				TxnMonitor.AddKey(cluster, policy, key);
			}

			ExecuteCommand command = new ExecuteCommand(cluster, policy, key, packageName, functionName, args);
			command.Execute();

			Record record = command.Record;

			if (record == null || record.bins == null)
			{
				return null;
			}

			IDictionary<string, object> map = record.bins;
			object obj;

			if (map.TryGetValue("SUCCESS", out obj))
			{
				return obj;
			}

			if (map.TryGetValue("FAILURE", out obj))
			{
				throw new AerospikeException(obj.ToString());
			}
			throw new AerospikeException("Invalid UDF return value");
		}

		/// <summary>
		/// Execute user defined function on server for each key and return results.
		/// The package name is used to locate the udf file location:
		/// <para>
		/// udf file = &lt;server udf dir&gt;/&lt;package name&gt;.lua
		/// </para>
		/// <para>
		/// Requires server version 6.0+
		/// </para>
		/// </summary>
		/// <param name="batchPolicy">batch configuration parameters, pass in null for defaults</param>
		/// <param name="udfPolicy">udf configuration parameters, pass in null for defaults</param>
		/// <param name="keys">array of unique record identifiers</param>
		/// <param name="packageName">server package name where user defined function resides</param>
		/// <param name="functionName">user defined function</param>
		/// <param name="functionArgs">arguments passed in to user defined function</param>
		/// <exception cref="AerospikeException.BatchRecordArray">which contains results for keys that did complete</exception>
		public BatchResults Execute
		(
			BatchPolicy batchPolicy,
			BatchUDFPolicy udfPolicy,
			Key[] keys,
			string packageName,
			string functionName,
			params Value[] functionArgs
		)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(MetricsOperation.Batch, ApiExecutionMode.Blocking);
			if (keys.Length == 0)
			{
				cluster.CaptureMetricsCall()?.CompleteSuccess();
				return new BatchResults([], true);
			}

			if (batchPolicy == null)
			{
				batchPolicy = mergedBatchParentPolicyWriteDefault;
			}
			else if (configProvider != null)
			{
				batchPolicy = BatchPolicy.MergeWrite(batchPolicy, configProvider);
			}

			if (udfPolicy == null)
			{
				udfPolicy = mergedBatchUDFPolicyDefault;
			}
			else if (configProvider != null)
			{
				udfPolicy = new BatchUDFPolicy(udfPolicy, configProvider);
			}

			if (batchPolicy.Txn != null)
			{
				TxnMonitor.AddKeys(cluster, batchPolicy, keys);
			}

			byte[] argBytes = Packer.Pack(functionArgs);

			BatchAttr attr = new BatchAttr();
			attr.SetUDF(batchPolicy, udfPolicy);

			BatchRecord[] records = new BatchRecord[keys.Length];

			for (int i = 0; i < keys.Length; i++)
			{
				records[i] = new BatchRecord(keys[i], attr.hasWrite);
			}

			try
			{
				BatchStatus status = new BatchStatus(true);
				List<BatchNode> batchNodes = BatchNode.GenerateList(cluster, batchPolicy, keys, records, attr.hasWrite, status);
				IBatchCommand[] commands = new IBatchCommand[batchNodes.Count];
				int count = 0;

				foreach (BatchNode bn in batchNodes)
				{
					if (bn.offsetsSize == 1)
					{
						int i = bn.offsets[0];
						commands[count++] = new BatchSingleUDF(
							cluster, batchPolicy, packageName, functionName, functionArgs, attr, records[i], status,
							bn.node);
					}
					else
					{
						commands[count++] = new BatchUDFCommand(
							cluster, bn, batchPolicy, keys, packageName, functionName, argBytes, records, attr, status);
					}
				}
				BatchExecutor.Execute(cluster, batchPolicy, commands, status);
				return new BatchResults(records, status.GetStatus());
			}
			catch (Exception e)
			{
				// Batch terminated on fatal error.
				throw new AerospikeException.BatchRecordArray(records, e);
			}
		}

		//----------------------------------------------------------
		// Query/Execute
		//----------------------------------------------------------

		/// <summary>
		/// Apply user defined function on records that match the background query statement filter.
		/// Records are not returned to the client.
		/// This asynchronous server call will return before the command is complete.  
		/// The user can optionally wait for command completion by using the returned 
		/// ExecuteTask instance.
		/// </summary>
		/// <param name="policy">configuration parameters, pass in null for defaults</param>
		/// <param name="statement">background query definition</param>
		/// <param name="packageName">server package where user defined function resides</param>
		/// <param name="functionName">function name</param>
		/// <param name="functionArgs">to pass to function name, if any</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public ExecuteTask Execute(WritePolicy policy, Statement statement, string packageName, string functionName, params Value[] functionArgs)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnlyData,
					ApiExecutionMode.Background);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			RejectTopK(statement);

			statement.PackageName = packageName;
			statement.FunctionName = functionName;
			statement.FunctionArgs = functionArgs;

			cluster.AddCommandCount();

			ulong taskId = statement.PrepareTaskId();
			Node[] nodes = cluster.ValidateNodes();
			Executor executor = new Executor(nodes.Length);

			foreach (Node node in nodes)
			{
				ServerCommand command = new ServerCommand(cluster, node, policy, statement, taskId);
				executor.AddCommand(command);
			}

			executor.Execute(nodes.Length);
			return new ExecuteTask(cluster, policy, statement, taskId);
		}

		/// <summary>
		/// Apply operations on records that match the background query statement filter.
		/// Records are not returned to the client.
		/// This asynchronous server call will return before the command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// ExecuteTask instance.
		/// </summary>
		/// <param name="policy">write configuration parameters, pass in null for defaults</param>
		/// <param name="statement">background query definition</param>
		/// <param name="operations">list of operations to be performed on selected records</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public ExecuteTask Execute(WritePolicy policy, Statement statement, params Operation[] operations)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnlyData,
					ApiExecutionMode.Background);
			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new WritePolicy(policy, configProvider);
			}

			RejectTopK(statement);

			if (operations.Length > 0)
			{
				statement.Operations = operations;
			}

			cluster.AddCommandCount();

			ulong taskId = statement.PrepareTaskId();
			Node[] nodes = cluster.ValidateNodes();
			Executor executor = new Executor(nodes.Length);

			foreach (Node node in nodes)
			{
				ServerCommand command = new ServerCommand(cluster, node, policy, statement, taskId);
				executor.AddCommand(command);
			}
			executor.Execute(nodes.Length);
			return new ExecuteTask(cluster, policy, statement, taskId);
		}

		//--------------------------------------------------------
		// Query functions
		//--------------------------------------------------------

		/// <summary>
		/// Execute query and call action for each record returned from server.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="statement">query definition</param>
		/// <param name="action">action methods to be called for each record</param>
		/// <exception cref="AerospikeException">if query fails</exception>
		public void Query(QueryPolicy policy, Statement statement, Action<Key, Record> action)
		{
			using (RecordSet rs = Query(policy, statement))
			{
				while (rs.Next())
				{
					action(rs.Key, rs.Record);
				}
			}
		}

		/// <summary>
		/// Execute query and return record iterator.  The query executor puts records on a queue in 
		/// separate threads.  The calling thread concurrently pops records off the queue through the 
		/// record iterator.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="statement">query definition</param>
		/// <exception cref="AerospikeException">if query fails</exception>
		public RecordSet Query(QueryPolicy policy, Statement statement)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedQueryPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new QueryPolicy(policy, configProvider);
			}

			ValidateTopK(policy, statement);

			Node[] nodes = cluster.ValidateNodes();

			if (cluster.hasPartitionQuery || statement.filter == null)
			{
				PartitionTracker tracker = new PartitionTracker(policy, statement, nodes);
				QueryPartitionExecutor executor = new QueryPartitionExecutor(cluster, policy, statement, nodes.Length, tracker);
				return executor.RecordSet;
			}
			else
			{
				QueryRecordExecutor executor = new QueryRecordExecutor(cluster, policy, statement, nodes);
				executor.Execute();
				return executor.RecordSet;
			}
		}

		/// <summary>
		/// Execute query on all server nodes and return records via the listener. This method will
		/// block until the query is complete. Listener callbacks are made within the scope of this call.
		/// <para>
		/// If <see cref="QueryPolicy.maxConcurrentNodes"/> is not 1, the supplied listener must handle
		/// shared data in a thread-safe manner, because the listener will be called by multiple query
		/// threads (one thread per node) in parallel.
		/// </para>
		/// <para>
		/// Requires server version 6.0+ if using a secondary index query.
		/// </para>
		/// </summary>
		/// <param name="policy">query configuration parameters, pass in null for defaults</param>
		/// <param name="statement">query definition</param>
		/// <param name="listener">where to send results</param>
		/// <exception cref="AerospikeException">if query fails</exception>
		public void Query(QueryPolicy policy, Statement statement, QueryListener listener)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedQueryPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new QueryPolicy(policy, configProvider);
			}

			RejectTopK(statement);

			Node[] nodes = cluster.ValidateNodes();

			if (cluster.hasPartitionQuery || statement.filter == null)
			{
				PartitionTracker tracker = new PartitionTracker(policy, statement, nodes);
				QueryListenerExecutor.execute(cluster, policy, statement, listener, tracker);
			}
			else
			{
				throw new AerospikeException(ResultCode.PARAMETER_ERROR, "Query by partition is not supported");
			}
		}

		/// <summary>
		/// Execute query for specified partitions and return records via the listener. This method will
		/// block until the query is complete. Listener callbacks are made within the scope of this call.
		/// <para>
		/// If <see cref="QueryPolicy.maxConcurrentNodes"/> is not 1, the supplied listener must handle
		/// shared data in a thread-safe manner, because the listener will be called by multiple query
		/// threads (one thread per node) in parallel.
		/// </para>
		/// <para>
		/// The completion status of all partitions is stored in the partitionFilter when the query terminates.
		/// This partitionFilter can then be used to resume an incomplete query at a later time.
		/// This is the preferred method for query terminate/resume functionality.
		/// </para>
		/// <para>
		/// Requires server version 6.0+ if using a secondary index query.
		/// </para>
		/// </summary>
		/// <param name="policy">query configuration parameters, pass in null for defaults</param>
		/// <param name="statement">query definition</param>
		/// <param name="partitionFilter">
		/// data partition filter. Set to <see cref="PartitionFilter.All"/> for all partitions.
		/// </param>
		/// <param name="listener">where to send results</param>
		/// <exception cref="AerospikeException">if query fails</exception>
		public void Query
		(
			QueryPolicy policy,
			Statement statement,
			PartitionFilter partitionFilter,
			QueryListener listener
		)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedQueryPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new QueryPolicy(policy, configProvider);
			}

			RejectTopK(statement);

			Node[] nodes = cluster.ValidateNodes();

			if (cluster.hasPartitionQuery || statement.filter == null)
			{
				PartitionTracker tracker = new PartitionTracker(policy, statement, nodes, partitionFilter);
				QueryListenerExecutor.execute(cluster, policy, statement, listener, tracker);
			}
			else
			{
				throw new AerospikeException(ResultCode.PARAMETER_ERROR, "Query by partition is not supported");
			}
		}

		/// <summary>
		/// Execute query for specified partitions and return record iterator.  The query executor puts
		/// records on a queue in separate threads.  The calling thread concurrently pops records off
		/// the queue through the record iterator.
		/// <para>
		/// Requires server version 6.0+ if using a secondary index query.
		/// </para>
		/// </summary>
		/// <param name="policy">query configuration parameters, pass in null for defaults</param>
		/// <param name="statement">query definition</param>
		/// <param name="partitionFilter">filter on a subset of data partitions</param>
		/// <exception cref="AerospikeException">if query fails</exception>
		public RecordSet QueryPartitions
		(
			QueryPolicy policy,
			Statement statement,
			PartitionFilter partitionFilter
		)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedQueryPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new QueryPolicy(policy, configProvider);
			}

			ValidateTopK(policy, statement, partitionFilter);

			Node[] nodes = cluster.ValidateNodes();

			if (cluster.hasPartitionQuery || statement.filter == null)
			{
				PartitionTracker tracker = new PartitionTracker(policy, statement, nodes, partitionFilter);
				QueryPartitionExecutor executor = new QueryPartitionExecutor(cluster, policy, statement, nodes.Length, tracker);
				return executor.RecordSet;
			}
			else
			{
				throw new AerospikeException(ResultCode.PARAMETER_ERROR, "QueryPartitions() not supported");
			}
		}

		private void ValidateTopK(QueryPolicy policy, Statement statement)
		{
			ValidateTopK(policy, statement, null);
		}

		private void ValidateTopK(QueryPolicy policy, Statement statement, PartitionFilter partitionFilter)
		{
			// Order-by without k is left for the server to reject, but a node that predates
			// Top-K skips the field and runs a plain query, so a mixed cluster fails up front.
			CheckOrderBySupport(statement);

			if (!statement.HasTopK)
			{
				return;
			}

			statement.ValidateTopK();

			if (!policy.includeBinData)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K is incompatible with includeBinData=false");
			}

#pragma warning disable 0618
			if (policy.maxRecords != 0)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K is incompatible with maxRecords");
			}
#pragma warning restore 0618

			if (!cluster.hasPartitionQuery)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K requires partition query support");
			}

			if (partitionFilter != null && PartitionFilterHasResumePoints(partitionFilter))
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K can't resume a partition filter from an earlier query");
			}
		}

		private void CheckOrderBySupport(Statement statement)
		{
			if (statement.HasOrderBy && !cluster.hasQueryOrderBy)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"orderBy/topK is not supported by all nodes in the cluster");
			}
		}

		/// <summary>
		/// Whether a partition filter carries resume state from an earlier paged query.
		/// Top-K rejects such filters before send.
		/// </summary>
		internal static bool PartitionFilterHasResumePoints(PartitionFilter filter)
		{
			if (filter.Digest != null)
			{
				return true;
			}

			PartitionStatus[] partitions = filter.Partitions;

			if (partitions == null)
			{
				return false;
			}

			foreach (PartitionStatus status in partitions)
			{
				if (status != null && (status.digest != null || status.bval != 0))
				{
					return true;
				}
			}
			return false;
		}

		protected void RejectTopK(Statement statement)
		{
			if (statement.HasTopK)
			{
				throw new AerospikeException(ResultCode.PARSE_ERROR,
					"Top-K is only supported by synchronous partition queries");
			}

			CheckOrderBySupport(statement);
		}

		/// <summary>
		/// Execute query, apply statement's aggregation function, and return result iterator. 
		/// The aggregation function should be located in a Lua script file that can be found from the 
		/// "LuaConfig.PackagePath" paths static variable.  The default package path is "udf/?.lua"
		/// where "?" is the packageName.
		/// <para>
		/// The query executor puts results on a queue in separate threads.  The calling thread 
		/// concurrently pops results off the queue through the ResultSet iterator.
		/// The aggregation function is called on both server and client (final reduce).
		/// Therefore, the Lua script file must also reside on both server and client.
		/// </para>
		/// </summary>
		/// <param name="policy">query configuration parameters, pass in null for defaults</param>
		/// <param name="statement">query definition</param>
		/// <param name="packageName">server package where user defined function resides</param>
		/// <param name="functionName">aggregation function name</param>
		/// <param name="functionArgs">arguments to pass to function name, if any</param>
		/// <exception cref="AerospikeException">if query fails</exception>
		public ResultSet QueryAggregate
		(
			QueryPolicy policy,
			Statement statement,
			string packageName,
			string functionName,
			params Value[] functionArgs
		)
		{
			statement.SetAggregateFunction(packageName, functionName, functionArgs);
			return QueryAggregate(policy, statement);
		}

		/// <summary>
		/// Execute query, apply statement's aggregation function, call action for each aggregation
		/// object returned from server. 
		/// </summary>
		/// <param name="policy">query configuration parameters, pass in null for defaults</param>
		/// <param name="statement">
		/// query definition with aggregate functions already initialized by SetAggregateFunction().
		/// </param>
		/// <param name="action">action methods to be called for each aggregation object</param>
		/// <exception cref="AerospikeException">if query fails</exception>
		public void QueryAggregate(QueryPolicy policy, Statement statement, Action<Object> action)
		{
			using (ResultSet rs = QueryAggregate(policy, statement))
			{
				while (rs.Next())
				{
					action(rs.Object);
				}
			}
		}

		/// <summary>
		/// Execute query, apply statement's aggregation function, and return result iterator. 
		/// The aggregation function should be initialized via the statement's SetAggregateFunction()
		/// and should be located in a Lua resource file located in an assembly.
		/// <para>
		/// The query executor puts results on a queue in separate threads.  The calling thread 
		/// concurrently pops results off the queue through the ResultSet iterator.
		/// The aggregation function is called on both server and client (final reduce).
		/// Therefore, the Lua script file must also reside on both server and client.
		/// </para>
		/// </summary>
		/// <param name="policy">query configuration parameters, pass in null for defaults</param>
		/// <param name="statement">
		/// query definition with aggregate functions already initialized by SetAggregateFunction().
		/// </param>
		/// <exception cref="AerospikeException">if query fails</exception>
		public ResultSet QueryAggregate(QueryPolicy policy, Statement statement)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.Query,
					ApiExecutionMode.Blocking);
			if (policy == null)
			{
				policy = mergedQueryPolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new QueryPolicy(policy, configProvider);
			}

			RejectTopK(statement);

			Node[] nodes = cluster.ValidateNodes();
			QueryAggregateExecutor executor = new QueryAggregateExecutor(cluster, policy, statement, nodes);
			executor.Execute();
			return executor.ResultSet;
		}

		//--------------------------------------------------------
		// Secondary Index functions
		//--------------------------------------------------------

		/// <summary>
		/// Create a set index for the given namespace and set.
		/// A set index is a secondary index specialized for record presence per set;
		/// no bin, type, context, or expression parameters are used.
		/// This asynchronous server call will return before command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// IndexTask instance.
		/// The supplied policy's <see cref="Policy.socketTimeout"/> is used for the create
		/// info command, each task polling command, and the task wait deadline. A null
		/// policy uses the socket timeout supplied by the client's default write policy.
		/// Requires server version 8.1.2+.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">set name (required for set indexes)</param>
		/// <param name="indexName">name of set index</param>
		/// <exception cref="AerospikeException">if index create fails</exception>
		public IndexTask CreateIndex
		(
			Policy policy,
			string ns,
			string setName,
			string indexName
		)
		{
			return CreateIndex(policy, ns, setName, indexName, null, default, IndexCollectionType.SET, (Expression)null, null);
		}

		/// <summary>
		/// Create scalar secondary index.
		/// This asynchronous server call will return before command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// IndexTask instance.
		/// The supplied policy's <see cref="Policy.socketTimeout"/> is used for the create
		/// info command, each task polling command, and the task wait deadline. A null
		/// policy uses the socket timeout supplied by the client's default write policy.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">optional set name - equivalent to database table</param>
		/// <param name="indexName">name of secondary index</param>
		/// <param name="binName">bin name that data is indexed on</param>
		/// <param name="indexType">underlying data type of secondary index</param>
		/// <exception cref="AerospikeException">if index create fails</exception>
		public IndexTask CreateIndex
		(
			Policy policy,
			string ns,
			string setName,
			string indexName,
			string binName,
			IndexType indexType
		)
		{
			return CreateIndex(policy, ns, setName, indexName, binName, indexType, IndexCollectionType.DEFAULT);
		}

		/// <summary>
		/// Create complex secondary index on bins containing collections.
		/// This asynchronous server call will return before command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// IndexTask instance.
		/// The supplied policy's <see cref="Policy.socketTimeout"/> is used for the create
		/// info command, each task polling command, and the task wait deadline. A null
		/// policy uses the socket timeout supplied by the client's default write policy.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">optional set name - equivalent to database table</param>
		/// <param name="indexName">name of secondary index</param>
		/// <param name="binName">bin name that data is indexed on</param>
		/// <param name="indexType">underlying data type of secondary index</param>
		/// <param name="indexCollectionType">index collection type</param>
		/// <param name="ctx">optional context to index on elements within a CDT</param>
		/// <exception cref="AerospikeException">if index create fails</exception>
		public IndexTask CreateIndex
		(
			Policy policy,
			string ns,
			string setName,
			string indexName,
			string binName,
			IndexType indexType,
			IndexCollectionType indexCollectionType,
			params CTX[] ctx
		)
		{
			return CreateIndex(policy, ns, setName, indexName, binName, indexType, indexCollectionType, null, ctx);
		}

		/// <summary>
		/// Create complex secondary index on bins containing collections.
		/// This asynchronous server call will return before command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// IndexTask instance.
		/// The supplied policy's <see cref="Policy.socketTimeout"/> is used for the create
		/// info command, each task polling command, and the task wait deadline. A null
		/// policy uses the socket timeout supplied by the client's default write policy.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">optional set name - equivalent to database table</param>
		/// <param name="indexName">name of secondary index</param>
		/// <param name="indexType">underlying data type of secondary index</param>
		/// <param name="indexCollectionType">index collection type</param>
		/// <param name="indexExpression">the expression to be indexed</param>
		/// <exception cref="AerospikeException">if index create fails</exception>
		public IndexTask CreateIndex
		(
			Policy policy,
			string ns,
			string setName,
			string indexName,
			IndexType indexType,
			IndexCollectionType indexCollectionType,
			Expression indexExpression
		)
		{
			return CreateIndex(policy, ns, setName, indexName, null, indexType, indexCollectionType, indexExpression, null);
		}

		private IndexTask CreateIndex(
			Policy policy,
			string ns,
			string setName,
			string indexName,
			string binName,
			IndexType indexType,
			IndexCollectionType indexCollectionType,
			Expression indexExpression,
			params CTX[] ctx
		)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Background);

			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			StringBuilder sb = new StringBuilder(1024);
			Node node = cluster.GetRandomNode();
			string createIndexCommand = node.serverVersion >= Node.SERVER_VERSION_8_1 ? "sindex-create:namespace=" : "sindex-create:ns=";

			sb.Append(createIndexCommand);
			sb.Append(ns);

			if (setName != null && setName.Length > 0)
			{
				sb.Append(";set=");
				sb.Append(setName);
			}

			sb.Append(";indexname=");
			sb.Append(indexName);

			if (indexCollectionType == IndexCollectionType.SET)
			{
				sb.Append(";indextype=set");
			}
			else
			{
				if (indexType == IndexType.NUMERIC && node.serverVersion >= Node.SERVER_VERSION_8_2_0)
				{
					indexType = IndexType.INTEGER;
				}
				else if (indexType == IndexType.INTEGER && node.serverVersion < Node.SERVER_VERSION_8_2_0)
				{
					indexType = IndexType.NUMERIC;
				}

				if (indexExpression != null)
				{
					sb.Append(";exp=");
					sb.Append(indexExpression.GetBase64());

					if (indexCollectionType != IndexCollectionType.DEFAULT)
					{
						sb.Append(";indextype=");
						sb.Append(indexCollectionType);
					}

					sb.Append(";type=");
					sb.Append(indexType);
				}
				else
				{
					if (ctx != null && ctx.Length > 0)
					{
						byte[] bytes = PackUtil.Pack(ctx);
						string base64 = Convert.ToBase64String(bytes);

						sb.Append(";context=");
						sb.Append(base64);
					}

					if (indexCollectionType != IndexCollectionType.DEFAULT)
					{
						sb.Append(";indextype=");
						sb.Append(indexCollectionType);
					}

					if (node.serverVersion >= Node.SERVER_VERSION_8_1)
					{
						sb.Append(";bin=");
						sb.Append(binName);
						sb.Append(";type=");
						sb.Append(indexType);
					}
					else
					{
						sb.Append(";indexdata=");
						sb.Append(binName);
						sb.Append(',');
						sb.Append(indexType);
					}
				}
			}

			// Send index command to one node. That node will distribute the command to other nodes.
			String response = SendInfoCommand(policy, node, sb.ToString());

			if (response.Equals("OK", StringComparison.CurrentCultureIgnoreCase))
			{
				// Return task that could optionally be polled for completion.
				return new IndexTask(cluster, policy, ns, indexName, true);
			}

			ParseInfoError("Create index failed", response);
			return null;
		}

		/// <summary>
		/// Delete secondary index.
		/// This asynchronous server call will return before command is complete.
		/// The user can optionally wait for command completion by using the returned
		/// IndexTask instance.
		/// </summary>
		/// <param name="policy">generic configuration parameters, pass in null for defaults</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="setName">optional set name - equivalent to database table</param>
		/// <param name="indexName">name of secondary index</param>
		/// <exception cref="AerospikeException">if index drop fails</exception>
		public IndexTask DropIndex(Policy policy, string ns, string setName, string indexName)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Background);

			if (policy == null)
			{
				policy = mergedWritePolicyDefault;
			}
			else if (configProvider != null)
			{
				policy = new Policy(policy, configProvider);
			}

			StringBuilder sb = new StringBuilder(500);
			Node node = cluster.GetRandomNode();
			string deleteIndexCommand = node.serverVersion >= Node.SERVER_VERSION_8_1 ? "sindex-delete:namespace=" : "sindex-delete:ns=";

			sb.Append(deleteIndexCommand);
			sb.Append(ns);

			if (setName != null && setName.Length > 0)
			{
				sb.Append(";set=");
				sb.Append(setName);
			}
			sb.Append(";indexname=");
			sb.Append(indexName);

			// Send index command to one node. That node will distribute the command to other nodes.
			String response = SendInfoCommand(policy, node, sb.ToString());

			if (response.Equals("OK", StringComparison.CurrentCultureIgnoreCase))
			{
				return new IndexTask(cluster, policy, ns, indexName, false);
			}

			ParseInfoError("Drop index failed", response);
			return null;
		}

		//-----------------------------------------------------------------
		// XDR - Cross datacenter replication
		//-----------------------------------------------------------------

		/// <summary>
		/// Set XDR filter for given datacenter name and namespace. The expression filter indicates
		/// which records XDR should ship to the datacenter.
		/// </summary>
		/// <param name="policy">info configuration parameters, pass in null for defaults</param>
		/// <param name="datacenter">XDR datacenter name</param>
		/// <param name="ns">namespace - equivalent to database name</param>
		/// <param name="filter">expression filter</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void SetXDRFilter(InfoPolicy policy, string datacenter, string ns, Expression filter)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			policy ??= infoPolicyDefault;

			// Send XDR command to one node. That node will distribute the XDR command to other nodes.
			string command = "xdr-set-filter:dc=" + datacenter + ";namespace=" + ns + ";exp=" + filter.GetBase64();
			Node node = cluster.GetRandomNode();
			string response = Info.Request(policy, node, command);

			if (response.Equals("ok", StringComparison.CurrentCultureIgnoreCase))
			{
				return;
			}

			ParseInfoError("xdr-set-filter failed", response);
		}

		//-------------------------------------------------------
		// User administration
		//-------------------------------------------------------

		/// <summary>
		/// Create user with password and roles.  Clear-text password will be hashed using bcrypt 
		/// before sending to server.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="user">user name</param>
		/// <param name="password">user password in clear-text format</param>
		/// <param name="roles">variable arguments array of role names.  Predefined roles are listed in Role.cs</param>		
		public void CreateUser(AdminPolicy policy, string user, string password, IList<string> roles)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			string hash = AdminCommand.HashPassword(password);
			AdminCommand command = new AdminCommand();
			command.CreateUser(cluster, policy, user, hash, roles);
		}

		/// <summary>
		/// Create PKI user with roles. PKI users are authenticated via TLS and a certificate instead of a password.
		/// WARNING: This function should only be called for server versions 8.1+. If this function is called for older server versions,
		/// an error will be returned.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="user">user name</param>
		/// <param name="roles">variable arguments array of role names.  Predefined roles are listed in Role.cs</param>		
		public void CreatePKIUser(AdminPolicy policy, string user, IList<string> roles)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new();
			command.CreatePKIUser(cluster, policy, user, roles);
		}

		/// <summary>
		/// Remove user from cluster.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="user">user name</param>
		public void DropUser(AdminPolicy policy, string user)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.DropUser(cluster, policy, user);
		}

		/// <summary>
		/// Change user's password.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="user">user name</param>
		/// <param name="password">user password in clear-text format</param>
		public void ChangePassword(AdminPolicy policy, string user, string password)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			if (cluster.user == null)
			{
				throw new AerospikeException("Invalid user");
			}

			byte[] userBytes = ByteUtil.StringToUtf8(user);
			byte[] passwordBytes = ByteUtil.StringToUtf8(password);

			string hash = AdminCommand.HashPassword(password);
			byte[] hashBytes = ByteUtil.StringToUtf8(hash);

			AdminCommand command = new AdminCommand();

			try
			{
				if (Util.ByteArrayEquals(userBytes, cluster.user))
				{
					// Change own password.
					command.ChangePassword(cluster, policy, userBytes, hash);
				}
				else
				{
					// Change other user's password by user admin.
					command.SetPassword(cluster, policy, userBytes, hash);
				}
			}
			catch (AerospikeException ae)
			{
				if (ae.Result == ResultCode.FORBIDDEN_PASSWORD)
				{
					throw new AerospikeException(ResultCode.FORBIDDEN_PASSWORD, "FORBIDDEN_PASSWORD (64): PKI user password not changeable");
				}
				else
				{
					throw;
				}
			}
			cluster.ChangePassword(userBytes, passwordBytes, hashBytes);
		}

		/// <summary>
		/// Add roles to user's list of roles.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="user">user name</param>
		/// <param name="roles">role names.  Predefined roles are listed in Role.cs</param>
		public void GrantRoles(AdminPolicy policy, string user, IList<string> roles)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.GrantRoles(cluster, policy, user, roles);
		}

		/// <summary>
		/// Remove roles from user's list of roles.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="user">user name</param>
		/// <param name="roles">role names.  Predefined roles are listed in Role.cs</param>
		public void RevokeRoles(AdminPolicy policy, string user, IList<string> roles)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.RevokeRoles(cluster, policy, user, roles);
		}

		/// <summary>
		/// Create user defined role.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name</param>
		/// <param name="privileges">privileges assigned to the role.</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void CreateRole(AdminPolicy policy, string roleName, IList<Privilege> privileges)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.CreateRole(cluster, policy, roleName, privileges);
		}

		/// <summary>
		/// Create user defined role with optional privileges and whitelist.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name</param>
		/// <param name="privileges">optional list of privileges assigned to role.</param>
		/// <param name="whitelist">
		/// optional list of allowable IP addresses assigned to role.
		/// IP addresses can contain wildcards (ie. 10.1.2.0/24).
		/// </param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void CreateRole(AdminPolicy policy, string roleName, IList<Privilege> privileges, IList<string> whitelist)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.CreateRole(cluster, policy, roleName, privileges, whitelist, 0, 0);
		}

		/// <summary>
		/// Create user defined role with optional privileges, whitelist and read/write quotas.
		/// Quotas require server security configuration "enable-quotas" to be set to true.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name</param>
		/// <param name="privileges">optional list of privileges assigned to role.</param>
		/// <param name="whitelist">
		/// optional list of allowable IP addresses assigned to role.
		/// IP addresses can contain wildcards (ie. 10.1.2.0/24).
		/// </param>
		/// <param name="readQuota">optional maximum reads per second limit, pass in zero for no limit.</param>
		/// <param name="writeQuota">optional maximum writes per second limit, pass in zero for no limit.</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void CreateRole
		(
			AdminPolicy policy,
			string roleName,
			IList<Privilege> privileges,
			IList<string> whitelist,
			int readQuota,
			int writeQuota
		)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.CreateRole(cluster, policy, roleName, privileges, whitelist, readQuota, writeQuota);
		}

		/// <summary>
		/// Drop user defined role.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void DropRole(AdminPolicy policy, string roleName)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.DropRole(cluster, policy, roleName);
		}

		/// <summary>
		/// Grant privileges to an user defined role.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name</param>
		/// <param name="privileges">privileges assigned to the role.</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void GrantPrivileges(AdminPolicy policy, string roleName, IList<Privilege> privileges)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.GrantPrivileges(cluster, policy, roleName, privileges);
		}

		/// <summary>
		/// Revoke privileges from an user defined role.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name</param>
		/// <param name="privileges">privileges assigned to the role.</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void RevokePrivileges(AdminPolicy policy, string roleName, IList<Privilege> privileges)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.RevokePrivileges(cluster, policy, roleName, privileges);
		}

		/// <summary>
		/// Set IP address whitelist for a role.  If whitelist is null or empty, remove existing whitelist from role.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name</param>
		/// <param name="whitelist">
		/// list of allowable IP addresses or null.
		/// IP addresses can contain wildcards (ie. 10.1.2.0/24).
		/// </param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void SetWhitelist(AdminPolicy policy, string roleName, IList<string> whitelist)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.SetWhitelist(cluster, policy, roleName, whitelist);
		}

		/// <summary>
		/// Set maximum reads/writes per second limits for a role.  If a quota is zero, the limit is removed.
		/// Quotas require server security configuration "enable-quotas" to be set to true.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name</param>
		/// <param name="readQuota">maximum reads per second limit, pass in zero for no limit.</param>
		/// <param name="writeQuota">maximum writes per second limit, pass in zero for no limit.</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public void SetQuotas(AdminPolicy policy, string roleName, int readQuota, int writeQuota)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand command = new AdminCommand();
			command.setQuotas(cluster, policy, roleName, readQuota, writeQuota);
		}

		/// <summary>
		/// Retrieve roles for a given user.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="user">user name filter</param>
		public User QueryUser(AdminPolicy policy, string user)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand.UserCommand command = new AdminCommand.UserCommand(1);
			return command.QueryUser(cluster, policy, user);
		}

		/// <summary>
		/// Retrieve all users and their roles.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		public List<User> QueryUsers(AdminPolicy policy)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand.UserCommand command = new AdminCommand.UserCommand(100);
			return command.QueryUsers(cluster, policy);
		}

		/// <summary>
		/// Retrieve role definition.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <param name="roleName">role name filter</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public Role QueryRole(AdminPolicy policy, string roleName)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand.RoleCommand command = new AdminCommand.RoleCommand(1);
			return command.QueryRole(cluster, policy, roleName);
		}

		/// <summary>
		/// Retrieve all roles.
		/// </summary>
		/// <param name="policy">admin configuration parameters, pass in null for defaults</param>
		/// <exception cref="AerospikeException">if command fails</exception>
		public List<Role> QueryRoles(AdminPolicy policy)
		{
			using ApiMetricsCall metrics =
				cluster.BeginApiMetrics(
					MetricsOperation.CountOnly,
					ApiExecutionMode.Blocking);
			AdminCommand.RoleCommand command = new AdminCommand.RoleCommand(100);
			return command.QueryRoles(cluster, policy);
		}

		//-------------------------------------------------------
		// Internal Methods
		//-------------------------------------------------------

		protected static bool HasWrite(Operation[] ops)
		{
			foreach (Operation op in ops)
			{
				if (Operation.IsWrite(op.type))
				{
					return true;
				}
			}
			return false;
		}

		private string SendInfoCommand(Policy policy, Node node, string command)
		{
			Connection conn = node.GetConnection(policy.socketTimeout);
			Info info;

			try
			{
				info = new Info(node, conn, command);
				node.PutConnection(conn);
			}
			catch (Exception)
			{
				node.CloseConnectionOnError(conn);
				throw;
			}
			return info.GetValue();
		}

		private void ParseInfoError(string prefix, string response)
		{
			Info.Error error = new(response);
			int code = (error.Code == 0) ? ResultCode.SERVER_ERROR : error.Code;

			string message = prefix + ": " + response;
			throw new AerospikeException(code, message);
		}

		private void JoinRecords(BatchPolicy policy, Record record, Join[] joins)
		{
			if (record == null)
			{
				return;
			}

			foreach (Join join in joins)
			{
				List<object> keyList = (List<object>)record.GetValue(join.leftKeysBinName);

				if (keyList != null)
				{
					Key[] keyArray = new Key[keyList.Count];
					int count = 0;

					foreach (object obj in keyList)
					{
						Value value = Value.Get(obj);
						keyArray[count++] = new Key(join.rightNamespace, join.rightSetName, value);
					}

					Record[] records;
					if (join.rightBinNames == null || join.rightBinNames.Length == 0)
					{
						records = Get(policy, keyArray);
					}
					else
					{
						records = Get(policy, keyArray, join.rightBinNames);
					}
					record.bins[join.leftKeysBinName] = records;
				}
			}
		}
	}
}
