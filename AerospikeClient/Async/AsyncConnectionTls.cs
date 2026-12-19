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
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;

namespace Aerospike.Client
{
	/// <summary>
	/// Async TLS connection.
	/// </summary>
	public sealed class AsyncConnectionTls : AsyncConnection
	{
		private const int READ = 0;
		private const int COMPLETE = 1;
		private const int ERROR = 2;

		private readonly AsyncCallback writeHandler;
		private readonly AsyncCallback readHandler;
		private SslStream sslStream;
		private Exception error;
		private byte[] buffer;
		private int offset;
		private int count;
		private int sendCount;
		private int state;
		private int handshakeStarted;

		internal bool HandshakeStarted =>
			Volatile.Read(ref handshakeStarted) != 0;

		public AsyncConnectionTls(AsyncNode node, IAsyncCommand command)
			: base(node, command)
		{
			this.writeHandler = SendEvent;
			this.readHandler = ReceiveEvent;
		}

		public override void Connect(IPEndPoint address)
		{
			SocketAsyncEventArgs args = new SocketAsyncEventArgs();
			args.RemoteEndPoint = address;
			args.Completed += ConnectComplete;

			if (!socket.ConnectAsync(args))
			{
				ConnectEvent(args);
			}
		}

		private void ConnectComplete(object sender, SocketAsyncEventArgs args)
		{
			try
			{
				if (args.LastOperation == SocketAsyncOperation.Connect)
				{
					ConnectEvent(args);
				}
				else
				{
					throw new AerospikeException("Invalid socket operation: " + args.LastOperation);
				}
			}
			catch (Exception e)
			{
				if (command == null)
				{
					Log.Error(node.cluster.context, "Received async event when connection is in pool.");
					return;
				}

				try
				{
					command.OnError(e);
				}
				catch (Exception ne)
				{
					Log.Error(node.cluster.context, "OnError failed: " + Util.GetErrorMessage(ne) +
						System.Environment.NewLine + "Original error: " + Util.GetErrorMessage(e));
				}
			}
		}

		private void ConnectEvent(SocketAsyncEventArgs args)
		{
			try
			{
				if (args.SocketError == SocketError.Success)
				{
					sslStream = new SslStream(new NetworkStream(socket, true), false);
					SslClientAuthenticationOptions options = TlsConnection.ClientOptions(
						node.cluster, node.host.tlsName, ValidateServerCertificate);
					Volatile.Write(ref handshakeStarted, 1);
					sslStream.AuthenticateAsClientAsync(options).ContinueWith(HandshakeComplete);
				}
				else
				{
					command.OnSocketError(args.SocketError);
				}
			}
			finally
			{
				args.Dispose();
			}
		}

		private bool ValidateServerCertificate
		(
			object sender,
			X509Certificate cert,
			X509Chain chain,
			SslPolicyErrors sslPolicyErrors
		)
		{
			return TlsConnection.ValidateCertificate(node.cluster, node.host.tlsName, cert, sslPolicyErrors);
		}

		private void HandshakeComplete(Task task)
		{
			try
			{
				if (task.IsFaulted)
				{
					command.OnError(task.Exception?.InnerException ?? task.Exception);
					return;
				}

				if (task.IsCanceled)
				{
					command.OnError(new OperationCanceledException("TLS handshake canceled"));
					return;
				}

				command.OnConnected();
			}
			catch (Exception e)
			{
				command.OnError(e);
			}
		}

		public override void Send(byte[] buffer, int offset, int count)
		{
			sendCount = count;
			sslStream.BeginWrite(buffer, offset, count, writeHandler, null);
		}

		private void SendEvent(IAsyncResult result)
		{
			try
			{
				sslStream.EndWrite(result);
				if (command is IAsyncByteProgress progress)
				{
					progress.OnBytesSent(sendCount);
				}
				command.SendComplete();
			}
			catch (Exception e)
			{
				command.OnError(e);
			}
		}

		public override void Receive(byte[] buffer, int offset, int count)
		{
			this.buffer = buffer;
			this.offset = offset;
			this.count = count;
			Receive();
		}

		private void Receive()
		{
			// Avoid recursive stack overflow by reading in a loop until read completes
			// asynchronously or there are no more bytes left to read.
			IAsyncResult result;

			while (true)
			{
				result = sslStream.BeginRead(buffer, offset, count, readHandler, null);

				if (result.CompletedSynchronously)
				{
					switch (state)
					{
						case COMPLETE:
							command.ReceiveComplete();
							return;

						case ERROR:
							command.OnError(error);
							return;

						default:
							break;
					}
				}
				else
				{
					break;
				}
			}
		}

		private void ReceiveEvent(IAsyncResult result)
		{
			if (result.CompletedSynchronously)
			{
				// Do not call command completed methods because that can result in a new 
				// Send()/Receive() call before the current sync BeginRead() has completed.
				// Instead, set the State which will be handled after BeginRead() is done.
				try
				{
					int received = sslStream.EndRead(result);

					if (received <= 0)
					{
						state = ERROR;
						error = new AerospikeException.Connection("Connection closed");
						return;
					}
					if (command is IAsyncByteProgress progress)
					{
						progress.OnBytesReceived(received);
					}

					MarkEverReceived();

					if (received < count)
					{
						offset += received;
						count -= received;
						state = READ;
						return;
					}

					state = COMPLETE;
				}
				catch (Exception e)
				{
					state = ERROR;
					error = e;
				}
			}
			else
			{
				// Command completed methods can be called directly on async events.
				try
				{
					int received = sslStream.EndRead(result);

					if (received <= 0)
					{
						command.OnError(new AerospikeException.Connection("Connection closed"));
						return;
					}
					if (command is IAsyncByteProgress progress)
					{
						progress.OnBytesReceived(received);
					}

					MarkEverReceived();

					if (received < count)
					{
						offset += received;
						count -= received;
						Receive();
						return;
					}

					command.ReceiveComplete();
				}
				catch (Exception e)
				{
					command.OnError(e);
				}
			}
		}

		public override void Reset()
		{
			command = null;
			buffer = null;
			error = null;
		}

		public override void Close()
		{
			try
			{
				sslStream.Dispose();
			}
			catch (Exception)
			{
			}

			base.Close();
		}
	}
}
