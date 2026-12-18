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
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Aerospike.Client;

namespace Aerospike.Test
{
	/// <summary>
	/// Connection.ReadFully with a command deadline, against a local socket that sends one
	/// byte at a time. No server needed.
	/// </summary>
	[TestClass]
	public class TestConnectionReadDeadline
	{
		private const int Length = 20;
		private const int ByteDelayMs = 50;
		private const int SocketTimeoutMs = 30000;
		private const int TotalTimeoutMs = 300;
		private const int MaxElapsedMs = 800;

		private TcpListener listener;
		private Thread sender;
		private Connection conn;

		[TestInitialize]
		public void SetUp()
		{
			listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start(1);

			sender = new Thread(() =>
			{
				try
				{
					using Socket s = listener.AcceptSocket();

					for (int i = 0; i < Length; i++)
					{
						s.Send(new byte[] { (byte)i });
						Thread.Sleep(ByteDelayMs);
					}
					// Hold the socket open until the client closes it.
					s.Receive(new byte[1]);
				}
				catch (Exception)
				{
					// Client closed the connection.
				}
			})
			{
				IsBackground = true
			};
			sender.Start();

			IPEndPoint endpoint = (IPEndPoint)listener.LocalEndpoint;
			conn = new Connection(endpoint, SocketTimeoutMs, null);
		}

		[TestCleanup]
		public void TearDown()
		{
			conn?.Close();
			listener.Stop();
			sender.Join(5000);
		}

		[TestMethod]
		public void SlowReadThrowsReadTimeoutAtDeadline()
		{
			byte[] buffer = new byte[Length];
			Stopwatch sw = Stopwatch.StartNew();
			DateTime deadline = DateTime.UtcNow.AddMilliseconds(TotalTimeoutMs);

			Connection.ReadTimeout rt = Assert.ThrowsExactly<Connection.ReadTimeout>(
				() => conn.ReadFully(buffer, Length, Command.STATE_READ_DETAIL, deadline));

			Assert.IsTrue(sw.ElapsedMilliseconds < MaxElapsedMs, "elapsed " + sw.ElapsedMilliseconds + " ms");
			Assert.IsTrue(rt.offset > 0 && rt.offset < Length, "offset " + rt.offset);
			Assert.AreEqual(Length, rt.length);
			Assert.AreEqual(Command.STATE_READ_DETAIL, rt.state);
		}

		[TestMethod]
		public void SlowReadWithZeroSocketTimeoutThrowsReadTimeoutAtDeadline()
		{
			conn.SetTimeout(0);

			byte[] buffer = new byte[Length];
			Stopwatch sw = Stopwatch.StartNew();
			DateTime deadline = DateTime.UtcNow.AddMilliseconds(TotalTimeoutMs);

			Assert.ThrowsExactly<Connection.ReadTimeout>(
				() => conn.ReadFully(buffer, Length, Command.STATE_READ_DETAIL, deadline));

			Assert.IsTrue(sw.ElapsedMilliseconds < MaxElapsedMs, "elapsed " + sw.ElapsedMilliseconds + " ms");
		}

		[TestMethod]
		public void PassedDeadlineThrowsReadTimeoutBeforeRead()
		{
			byte[] buffer = new byte[Length];
			DateTime deadline = DateTime.UtcNow.AddMilliseconds(-1);

			Connection.ReadTimeout rt = Assert.ThrowsExactly<Connection.ReadTimeout>(
				() => conn.ReadFully(buffer, Length, Command.STATE_READ_HEADER, deadline));

			Assert.AreEqual(0, rt.offset);
			Assert.AreEqual(Command.STATE_READ_HEADER, rt.state);
		}

		[TestMethod]
		public void NoDeadlineReadsAllBytes()
		{
			byte[] buffer = new byte[Length];
			conn.ReadFully(buffer, Length, Command.STATE_READ_DETAIL, DateTime.MinValue);

			for (int i = 0; i < Length; i++)
			{
				Assert.AreEqual((byte)i, buffer[i], "byte " + i);
			}
		}

		[TestMethod]
		public void StateOverloadReadsAllBytes()
		{
			byte[] buffer = new byte[Length];
			conn.ReadFully(buffer, Length, Command.STATE_READ_DETAIL);
			Assert.AreEqual((byte)(Length - 1), buffer[Length - 1]);
		}

		[TestMethod]
		public void ReadWaitMillisIsCappedBySocketTimeout()
		{
			DateTime deadline = DateTime.UtcNow.AddSeconds(60);
			Assert.AreEqual(100, Connection.ReadWaitMillis(null, 0, 1, Command.STATE_READ_HEADER, 100, deadline));
		}

		[TestMethod]
		public void ReadWaitMillisIsCappedByDeadline()
		{
			DateTime deadline = DateTime.UtcNow.AddMilliseconds(200);
			int wait = Connection.ReadWaitMillis(null, 0, 1, Command.STATE_READ_HEADER, SocketTimeoutMs, deadline);
			Assert.IsTrue(wait > 0 && wait <= 200, "wait " + wait);

			wait = Connection.ReadWaitMillis(null, 0, 1, Command.STATE_READ_HEADER, 0, deadline);
			Assert.IsTrue(wait > 0 && wait <= 200, "wait " + wait);
		}
	}
}
