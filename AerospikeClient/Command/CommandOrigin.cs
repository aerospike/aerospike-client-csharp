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
	/// Who started a command. Metrics count a user call once. A command that a
	/// transaction coordinator starts must not count again and must not complete the call.
	/// </summary>
	internal enum CommandOrigin
	{
		/// <summary>
		/// The command is the user's own command, or a per-node command of a user batch.
		/// It records its attempt metrics and its command latency. A single-record command
		/// also records the API usage and the command count; the batch executor does this for
		/// the batch. A single-record command completes the call in the async path.
		/// Public constructors always use this value.
		/// </summary>
		UserCall,

		/// <summary>
		/// The command or executor is started by a transaction coordinator (monitor add-keys,
		/// verify, roll, mark-roll-forward, close). It records no usage and no command count,
		/// and it never completes the user call in the async path. The user's own command or
		/// the coordinator does. Do not use this value for the per-node commands of a user
		/// batch: they would lose their attempt metrics.
		/// </summary>
		Internal
	}
}
