using FluentAssertions;
using Microsoft.Extensions.Options;
using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Secs4Net.UnitTests;

/// <summary>
/// When an HSMS session ends, the passive (equipment) side must close it completely and wait for the next host,
/// whatever happens meanwhile: the host resets the connection, a <see cref="HsmsConnection.ConnectionChanged"/> subscriber
/// throws or is slow, or a control message of the ended session is still being handled.
/// </summary>
/// <remarks>The host sends raw HSMS bytes, so each test decides how and when the connection ends.</remarks>
public sealed class HsmsConnectionSessionEndTests
{
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task SubscriberThrowsOnRetry_NextHostIsStillSelected()
    {
        await using var equipment = new Equipment();
        var failures = 0;
        equipment.Connection.ConnectionChanged += (_, state) =>
        {
            if (state is ConnectionState.Retry && Interlocked.Exchange(ref failures, 1) == 0)
            {
                throw new InvalidOperationException("The subscriber failed on Retry.");
            }
        };
        equipment.Start();

        equipment.ConnectSelectedHost().Dispose();

        using var next = equipment.ConnectHost();
        next.Select().Should().BeTrue("a failing subscriber must not stop the equipment from waiting for the next host");
        failures.Should().Be(1);
    }

    [Fact]
    public async Task SubscriberThrowsOnConnectingAgain_NextHostIsStillSelected()
    {
        await using var equipment = new Equipment();
        var connecting = 0;
        equipment.Connection.ConnectionChanged += (_, state) =>
        {
            if (state is ConnectionState.Connecting && Interlocked.Increment(ref connecting) == 2)
            {
                throw new InvalidOperationException("The subscriber failed when the equipment started waiting again.");
            }
        };
        equipment.Start();

        equipment.ConnectSelectedHost().Dispose();

        using var next = equipment.ConnectHost();
        next.Select().Should().BeTrue("a failing subscriber must not stop the equipment from waiting for the next host");
    }

    [Fact]
    public async Task SubscriberOutlastsT7AndThrowsOnSelected_T7DoesNotEndTheSelectedSession()
    {
        const int t7 = 300;
        await using var equipment = new Equipment(t7);
        equipment.Connection.ConnectionChanged += (_, state) =>
        {
            if (state is ConnectionState.Selected)
            {
                // A subscriber waiting for a busy UI thread: T7 has to be stopped before it is told, not after it returns.
                Thread.Sleep(2 * t7);
                throw new InvalidOperationException("The subscriber failed on Selected.");
            }
        };
        equipment.Start();
        using var host = equipment.ConnectSelectedHost();

        // T7 runs from the TCP connection until the session is selected; to show it was stopped, the test has to outlast it.
        await Task.Delay(3 * t7);

        host.Send(MessageType.LinkTestRequest);
        host.Receive().Should().Be(MessageType.LinkTestResponse, "the session was selected, so T7 must not end it");
    }

    [Fact]
    public async Task SelectIsHandledAfterItsSessionEnded_NextSessionIsNotSelected()
    {
        var logger = new TestLogger(pauseAt: "Receive Control message: SelectRequest");
        await using var equipment = new Equipment(logger: logger);
        equipment.Start();

        var first = equipment.ConnectHost();
        first.Send(MessageType.SelectRequest);
        logger.WaitUntilPaused().Should().BeTrue("the equipment has to be handling the Select.req of the first host");
        first.Dispose();
        using var next = equipment.ConnectHost();
        Eventually(() => equipment.Reports.Count(s => s is ConnectionState.Connected) == 2)
            .Should().BeTrue("the equipment has to accept the next host while the Select.req is still being handled");
        logger.Resume();

        // Control messages are handled one at a time: once the link test is answered, the Select.req has been handled.
        next.Send(MessageType.LinkTestRequest);
        next.ReceiveUntil(MessageType.LinkTestResponse).Should().BeTrue();
        equipment.Connection.State.Should().Be(
            ConnectionState.Connected,
            "only the first host asked to select, and its session had ended before the select finished");
    }

    [Fact]
    public async Task SeparateIsHandledAfterItsSessionEnded_NextSessionStays()
    {
        var logger = new TestLogger(pauseAt: "Receive Control message: SeparateRequest");
        await using var equipment = new Equipment(logger: logger);
        equipment.Start();

        var first = equipment.ConnectSelectedHost();
        first.Send(MessageType.SeparateRequest);
        logger.WaitUntilPaused().Should().BeTrue("the equipment has to be handling the Separate.req of the first host");
        first.Dispose();
        using var next = equipment.ConnectHost();
        Eventually(() => equipment.Reports.Count(s => s is ConnectionState.Connected) == 2)
            .Should().BeTrue("the equipment has to accept the next host while the Separate.req is still being handled");
        logger.Resume();

        next.Send(MessageType.LinkTestRequest);
        next.ReceiveUntil(MessageType.LinkTestResponse).Should().BeTrue("the Separate.req belonged to the first host, so it must not end the next session");
        equipment.Reports.Count(s => s is ConnectionState.Retry).Should().Be(1);
    }

    [Fact]
    public async Task SubscriberIsSlowOnSelected_LaterReportsWaitAndKeepTheirOrder()
    {
        await using var equipment = new Equipment();
        // Not disposed: when this test fails, the subscriber may still be waiting on it.
        var selectedMayReturn = new ManualResetEventSlim();
        equipment.Connection.ConnectionChanged += (_, state) =>
        {
            if (state is ConnectionState.Selected)
            {
                selectedMayReturn.Wait(WaitLimit);
            }
        };
        equipment.Start();

        var first = equipment.ConnectHost();
        first.Select().Should().BeTrue();
        Eventually(() => equipment.Reports.Contains(ConnectionState.Selected)).Should().BeTrue();
        first.Dispose();
        using var next = equipment.ConnectHost();
        Eventually(() => equipment.Connection.State is ConnectionState.Connected)
            .Should().BeTrue("ending the session and accepting the next host must not wait for the subscriber");

        equipment.Reports.Should().Equal(
            [ConnectionState.Connecting, ConnectionState.Connected, ConnectionState.Selected],
            "a subscriber reporting the state as it is told would end up Selected if Retry overtook it");
        selectedMayReturn.Set();
        Eventually(() => equipment.Reports.Length == 6).Should().BeTrue();
        equipment.Reports.Should().Equal(
            ConnectionState.Connecting,
            ConnectionState.Connected,
            ConnectionState.Selected,
            ConnectionState.Retry,
            ConnectionState.Connecting,
            ConnectionState.Connected);
    }

    private static bool Eventually(Func<bool> condition)
    {
        var clock = Stopwatch.StartNew();
        var spin = new SpinWait();
        while (!condition())
        {
            if (clock.Elapsed > WaitLimit)
            {
                return false;
            }

            spin.SpinOnce();
        }

        return true;
    }

    private static int GetFreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>The passive side, with every <see cref="HsmsConnection.ConnectionChanged"/> report recorded.</summary>
    private sealed class Equipment : IAsyncDisposable
    {
        private readonly int _port = GetFreePort();
        private readonly ConcurrentQueue<ConnectionState> _reports = new();

        public Equipment(int t7 = 10_000, ISecsGemLogger? logger = null)
        {
            Connection = new HsmsConnection(
                Options.Create(new SecsGemOptions { IsActive = false, IpAddress = "127.0.0.1", Port = _port, T7 = t7 }),
                logger ?? new TestLogger());
            Connection.ConnectionChanged += (_, state) => _reports.Enqueue(state);
        }

        public HsmsConnection Connection { get; }

        /// <summary>The reports received so far, in the order they arrived.</summary>
        public ConnectionState[] Reports => _reports.ToArray();

        public void Start() => Connection.Start(CancellationToken.None);

        public Host ConnectHost() => new(_port);

        public Host ConnectSelectedHost()
        {
            var host = ConnectHost();
            host.Select().Should().BeTrue("the host has to be selected before the test starts");
            Eventually(() => Connection.State is ConnectionState.Selected).Should().BeTrue("the equipment has to be selected before the test starts");
            return host;
        }

        public ValueTask DisposeAsync() => Connection.DisposeAsync();
    }

    private sealed class Host : IDisposable
    {
        private readonly Socket _socket = new(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
            ReceiveTimeout = (int)WaitLimit.TotalMilliseconds,
        };

        public Host(int port) => _socket.Connect(IPAddress.Loopback, port);

        /// <summary>Sends a control message: length 10, session ID 0xFFFF, PType 0, the given SType, system bytes 1.</summary>
        public void Send(MessageType type) => _socket.Send(new byte[] { 0, 0, 0, 10, 0xFF, 0xFF, 0, 0, 0, (byte)type, 0, 0, 0, 1 });

        /// <summary>The type of the next control message, or <see langword="null"/> when the connection was closed or nothing arrived in time.</summary>
        public MessageType? Receive()
        {
            var message = new byte[14];
            try
            {
                for (var read = 0; read < message.Length;)
                {
                    var count = _socket.Receive(message, read, message.Length - read, SocketFlags.None);
                    if (count == 0)
                    {
                        return null;
                    }

                    read += count;
                }
            }
            catch (SocketException)
            {
                return null;
            }

            return (MessageType)message[9];
        }

        public bool Select()
        {
            Send(MessageType.SelectRequest);
            return Receive() is MessageType.SelectResponse;
        }

        /// <summary>Skips other control messages until <paramref name="type"/> arrives.</summary>
        public bool ReceiveUntil(MessageType type)
        {
            while (Receive() is { } received)
            {
                if (received == type)
                {
                    return true;
                }
            }

            return false;
        }

        public void Dispose() => _socket.Dispose();
    }

    /// <summary>Discards the log; can hold the thread that writes <c>pauseAt</c> until the test resumes it.</summary>
    private sealed class TestLogger(string? pauseAt = null) : ISecsGemLogger
    {
        private readonly ManualResetEventSlim _paused = new();
        private readonly ManualResetEventSlim _resumed = new();

        public bool WaitUntilPaused() => _paused.Wait(WaitLimit);

        public void Resume() => _resumed.Set();

        public void Info(string msg)
        {
            if (msg == pauseAt && !_paused.IsSet)
            {
                _paused.Set();
                _resumed.Wait(WaitLimit);
            }
        }

        public void MessageIn(SecsMessage msg, int id) { }

        public void MessageOut(SecsMessage msg, int id) { }

        public void Debug(string msg) { }

        public void Warning(string msg) { }

        public void Error(string msg) { }

        public void Error(string msg, Exception ex) { }

        public void Error(string msg, SecsMessage? message, Exception? ex) { }
    }
}
