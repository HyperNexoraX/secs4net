using FluentAssertions;
using Microsoft.Extensions.Options;
using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Secs4Net.UnitTests;

/// <summary>
/// When an HSMS session ends, the passive (equipment) side must close it completely and wait for the next host,
/// whatever happens meanwhile: the host resets the connection, a <see cref="HsmsConnection.ConnectionChanged"/> subscriber
/// throws or is slow, or a message or timer of the ended session is still being handled.
/// A message is handled for the session it came from, however late: it must never act on the next session.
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

    // The tests below hold a message of the first session until the next host is connected: whenever it is handled,
    // it has to act on the session it came from. Each next host checks, with its own link test, that nothing of the
    // first session reached it: control messages are handled one at a time, so its link test is answered last.

    [Fact]
    public async Task SeparateIsQueuedUntilTheNextHostConnected_NextSessionStays()
    {
        await using var equipment = new Equipment();
        equipment.Start();
        var gem = equipment.StartGem();
        var first = equipment.ConnectSelectedHost();

        Host next;
        using (equipment.HoldSendLock())
        {
            // The Linktest.rsp waits for the send lock, so the Separate.req behind it waits in the queue.
            first.Send(MessageType.LinkTestRequest, id: 7);
            first.Send(MessageType.SeparateRequest, id: 8);
            first.SendData(stream: 1, function: 1, replyExpected: false, id: 9);
            // The messages of a host are decoded in order: once the data message arrives, the Separate.req is queued.
            var primary = await NextPrimaryAsync(gem);
            primary.Should().NotBeNull("the Separate.req has to be queued before the first host leaves");
            primary!.Id.Should().Be(9);
            first.Dispose();
            next = equipment.ConnectHost();
            Eventually(() => equipment.Reports.Count(s => s is ConnectionState.Connected) == 2)
                .Should().BeTrue("the equipment has to accept the next host while the Separate.req is still queued");
        }

        using (next)
        {
            NextHostGetsOnlyItsOwnLinkTestResponse(next);
            equipment.Reports.Count(s => s is ConnectionState.Retry)
                .Should().Be(1, "the Separate.req belonged to the first host, so it must not end the next session");
        }
    }

    [Fact]
    public async Task LinkTestIsHandledAfterItsSessionEnded_NextHostGetsNoLinkTestResponse()
    {
        var logger = new TestLogger(pauseAt: "Receive Control message: LinkTestRequest");
        await using var equipment = new Equipment(logger: logger);
        equipment.Start();

        var first = equipment.ConnectSelectedHost();
        first.Send(MessageType.LinkTestRequest, id: 7);
        logger.WaitUntilPaused().Should().BeTrue("the equipment has to be handling the Linktest.req of the first host");
        first.Dispose();
        using var next = equipment.ConnectHost();
        Eventually(() => equipment.Reports.Count(s => s is ConnectionState.Connected) == 2)
            .Should().BeTrue("the equipment has to accept the next host while the Linktest.req is still being handled");
        logger.Resume();

        NextHostGetsOnlyItsOwnLinkTestResponse(next);
    }

    [Fact]
    public async Task SelectIsHandledAfterItsSessionEnded_NextHostGetsNoSelectResponse()
    {
        var logger = new TestLogger(pauseAt: "Receive Control message: SelectRequest");
        await using var equipment = new Equipment(logger: logger);
        equipment.Start();

        var first = equipment.ConnectHost();
        first.Send(MessageType.SelectRequest, id: 7);
        logger.WaitUntilPaused().Should().BeTrue("the equipment has to be handling the Select.req of the first host");
        first.Dispose();
        using var next = equipment.ConnectHost();
        Eventually(() => equipment.Reports.Count(s => s is ConnectionState.Connected) == 2)
            .Should().BeTrue("the equipment has to accept the next host while the Select.req is still being handled");
        logger.Resume();

        NextHostGetsOnlyItsOwnLinkTestResponse(next);
        equipment.Connection.State.Should().Be(ConnectionState.Connected, "the next host has not asked to select");
    }

    [Fact]
    public async Task T7OfAnEndedSessionFiresLate_NextSessionStays()
    {
        const int t7 = 300;
        var logger = new TestLogger(pauseAt: "T7 Timeout: 0 sec.");
        await using var equipment = new Equipment(t7, logger);
        equipment.Start();

        // Not selected, so T7 fires for the first host; the test holds it while the next host connects and selects.
        var first = equipment.ConnectHost();
        logger.WaitUntilPaused().Should().BeTrue("T7 of the first host has to fire");
        first.Dispose();
        using var next = equipment.ConnectSelectedHost();
        logger.Resume();

        Eventually(() => equipment.Reports.Count(s => s is ConnectionState.Retry) == 2
                || logger.Logged(line => line == "Ignored the end of a session that has already ended: T7 timeout."))
            .Should().BeTrue("the late T7 either ends a session or is ignored");
        equipment.Reports.Count(s => s is ConnectionState.Retry)
            .Should().Be(1, "T7 belonged to the first host, so it must not end the next session");
        NextHostGetsOnlyItsOwnLinkTestResponse(next);
    }

    [Fact]
    public async Task PrimaryIsRepliedAfterItsSessionEnded_ReplyIsNotSentToTheNextHost()
    {
        await using var equipment = new Equipment();
        equipment.Start();
        var gem = equipment.StartGem();

        var first = equipment.ConnectSelectedHost();
        first.SendData(stream: 1, function: 1, replyExpected: true, id: 77);
        var primary = await NextPrimaryAsync(gem);
        primary.Should().NotBeNull("the application has to get the S1F1 of the first host");
        first.Dispose();
        using var next = equipment.ConnectSelectedHost();

        (await primary!.TryReplyAsync(new SecsMessage(1, 2, replyExpected: false)))
            .Should().BeFalse("the host that asked has left, so there is nobody to reply to");
        NextHostGetsOnlyItsOwnLinkTestResponse(next);
    }

    [Fact]
    public async Task PrimaryIsRepliedAfterItsSessionEndedBeforeTheNextHostCame_ReplyIsNotSent()
    {
        await using var equipment = new Equipment();
        equipment.Start();
        var gem = equipment.StartGem();

        var first = equipment.ConnectSelectedHost();
        first.SendData(stream: 1, function: 1, replyExpected: true, id: 77);
        var primary = await NextPrimaryAsync(gem);
        primary.Should().NotBeNull("the application has to get the S1F1 of the first host");
        first.Dispose();
        Eventually(() => equipment.Reports.Contains(ConnectionState.Retry))
            .Should().BeTrue("the equipment has to see the first host leave");

        // The same late reply as above, but no host has come yet: the answer must not depend on how far the next host got.
        (await primary!.TryReplyAsync(new SecsMessage(1, 2, replyExpected: false)))
            .Should().BeFalse("the host that asked has left, so there is nobody to reply to");
    }

    [Fact]
    public async Task UnrecognizedDeviceIdIsHandledAfterItsSessionEnded_NextHostGetsNoS9F1()
    {
        var logger = new TestLogger(pauseAt: "Received Unrecognized Device Id Message");
        await using var equipment = new Equipment(logger: logger);
        equipment.Start();
        equipment.StartGem();

        var first = equipment.ConnectSelectedHost();
        first.SendData(stream: 1, function: 3, replyExpected: false, id: 77, deviceId: 5);
        logger.WaitUntilPaused().Should().BeTrue("the equipment has to be handling the message with the wrong device ID");
        first.Dispose();
        using var next = equipment.ConnectSelectedHost();
        logger.Resume();

        Eventually(() => logger.Logged(line => line.StartsWith("MessageOut S9F1 ") || line.StartsWith("Data message not sent, its session has ended")))
            .Should().BeTrue("the S9F1 is either sent or dropped");
        NextHostGetsOnlyItsOwnLinkTestResponse(next);
    }

    [Fact]
    public async Task PrimaryOfAnEndedSessionIsNotTakenYet_ApplicationGetsOnlyTheNextHosts()
    {
        var logger = new TestLogger();
        await using var equipment = new Equipment(logger: logger);
        equipment.Start();
        var gem = equipment.StartGem();

        var first = equipment.ConnectSelectedHost();
        first.SendData(stream: 1, function: 1, replyExpected: true, id: 77);
        Eventually(() => logger.Logged(line => line == "MessageIn S1F1 77"))
            .Should().BeTrue("the S1F1 of the first host has to be waiting for the application");
        first.Dispose();
        using var next = equipment.ConnectSelectedHost();
        next.SendData(stream: 1, function: 1, replyExpected: true, id: 88);

        var primary = await NextPrimaryAsync(gem);
        primary.Should().NotBeNull();
        primary!.Id.Should().Be(88, "the first host has left, so its command must not be carried out");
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

    /// <summary>The next host gets the answer to its own link test, and nothing before it.</summary>
    private static void NextHostGetsOnlyItsOwnLinkTestResponse(Host next)
    {
        next.Send(MessageType.LinkTestRequest, id: 20);
        next.ReceiveMessage().Should().Be(
            new HostMessage(MessageType.LinkTestResponse, Stream: 0, Function: 0, Id: 20),
            "nothing of the first host's session may reach the next host, and the next session has to stay");
    }

    private static int GetFreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    /// <summary>The next primary message the application gets, or <see langword="null"/> when none arrives in time.</summary>
    private static async Task<PrimaryMessageWrapper?> NextPrimaryAsync(SecsGem gem)
    {
        using var timeout = new CancellationTokenSource(WaitLimit);
        try
        {
            await foreach (var primary in gem.GetPrimaryMessageAsync(timeout.Token))
            {
                return primary;
            }
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
        }

        return null;
    }

    /// <summary>The passive side, with every <see cref="HsmsConnection.ConnectionChanged"/> report recorded.</summary>
    private sealed class Equipment : IAsyncDisposable
    {
        private readonly int _port = GetFreePort();
        private readonly ConcurrentQueue<ConnectionState> _reports = new();
        private readonly ISecsGemLogger _logger;
        private SecsGem? _gem;

        public Equipment(int t7 = 10_000, ISecsGemLogger? logger = null)
        {
            _logger = logger ?? new TestLogger();
            Connection = new HsmsConnection(
                Options.Create(new SecsGemOptions { IsActive = false, IpAddress = "127.0.0.1", Port = _port, T7 = t7 }),
                _logger);
            Connection.ConnectionChanged += (_, state) => _reports.Enqueue(state);
        }

        public HsmsConnection Connection { get; }

        /// <summary>The reports received so far, in the order they arrived.</summary>
        public ConnectionState[] Reports => _reports.ToArray();

        public void Start() => Connection.Start(CancellationToken.None);

        /// <summary>Starts handling data messages, the way an application does; device ID 0.</summary>
        public SecsGem StartGem()
            => _gem = new SecsGem(Options.Create(new SecsGemOptions { DeviceId = 0 }), Connection, _logger);

        /// <summary>
        /// Holds the lock the equipment sends under, so a control message being answered waits there
        /// and the control messages after it wait in the queue: they are handled one at a time.
        /// </summary>
        public IDisposable HoldSendLock()
        {
            var field = typeof(HsmsConnection).GetField("_sendLock", BindingFlags.NonPublic | BindingFlags.Instance);
            field.Should().NotBeNull("the test holds the send lock of HsmsConnection; if it was renamed, rename it here too");
            var sendLock = (SemaphoreSlim)field!.GetValue(Connection)!;
            sendLock.Wait(WaitLimit).Should().BeTrue("nothing else should be sending when the test starts");
            return new SendLockHold(sendLock);
        }

        public Host ConnectHost() => new(_port);

        public Host ConnectSelectedHost()
        {
            var host = ConnectHost();
            host.Select().Should().BeTrue("the host has to be selected before the test starts");
            Eventually(() => Connection.State is ConnectionState.Selected).Should().BeTrue("the equipment has to be selected before the test starts");
            return host;
        }

        public ValueTask DisposeAsync()
        {
            _gem?.Dispose();
            return Connection.DisposeAsync();
        }

        private sealed class SendLockHold(SemaphoreSlim sendLock) : IDisposable
        {
            public void Dispose() => sendLock.Release();
        }
    }

    /// <summary>A message as the host receives it.</summary>
    private readonly record struct HostMessage(MessageType Type, byte Stream, byte Function, int Id);

    private sealed class Host : IDisposable
    {
        private readonly Socket _socket = new(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
            ReceiveTimeout = (int)WaitLimit.TotalMilliseconds,
        };

        public Host(int port) => _socket.Connect(IPAddress.Loopback, port);

        /// <summary>Sends a control message: length 10, session ID 0xFFFF, PType 0, the given SType, system bytes 1.</summary>
        public void Send(MessageType type) => Send(type, id: 1);

        /// <summary>Sends a control message: length 10, session ID 0xFFFF, PType 0, the given SType and system bytes.</summary>
        public void Send(MessageType type, int id)
            => _socket.Send(new byte[] { 0, 0, 0, 10, 0xFF, 0xFF, 0, 0, 0, (byte)type, (byte)(id >> 24), (byte)(id >> 16), (byte)(id >> 8), (byte)id });

        /// <summary>Sends a data message without a body: the given device ID, stream, function, W-bit and system bytes.</summary>
        public void SendData(byte stream, byte function, bool replyExpected, int id, ushort deviceId = 0)
            => _socket.Send(new byte[]
            {
                0, 0, 0, 10,
                (byte)(deviceId >> 8), (byte)deviceId, (byte)(stream | (replyExpected ? 0x80 : 0)), function, 0, 0,
                (byte)(id >> 24), (byte)(id >> 16), (byte)(id >> 8), (byte)id,
            });

        /// <summary>The type of the next message, or <see langword="null"/> when the connection was closed or nothing arrived in time.</summary>
        public MessageType? Receive() => ReceiveMessage()?.Type;

        /// <summary>The next message, or <see langword="null"/> when the connection was closed or nothing arrived in time.</summary>
        public HostMessage? ReceiveMessage()
        {
            var length = new byte[4];
            if (!ReceiveExactly(length))
            {
                return null;
            }

            var body = new byte[(length[0] << 24) | (length[1] << 16) | (length[2] << 8) | length[3]];
            if (!ReceiveExactly(body))
            {
                return null;
            }

            return new HostMessage(
                (MessageType)body[5],
                (byte)(body[2] & 0x7F),
                body[3],
                (body[6] << 24) | (body[7] << 16) | (body[8] << 8) | body[9]);
        }

        private bool ReceiveExactly(byte[] buffer)
        {
            try
            {
                for (var read = 0; read < buffer.Length;)
                {
                    var count = _socket.Receive(buffer, read, buffer.Length - read, SocketFlags.None);
                    if (count == 0)
                    {
                        return false;
                    }

                    read += count;
                }
            }
            catch (SocketException)
            {
                return false;
            }

            return true;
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

    /// <summary>
    /// Keeps the log lines; can hold the thread that writes <c>pauseAt</c>, at any level, until the test resumes it.
    /// Messages are kept as <c>MessageIn S1F1 77</c> and <c>MessageOut S9F1 5</c>.
    /// </summary>
    private sealed class TestLogger(string? pauseAt = null) : ISecsGemLogger
    {
        private readonly ManualResetEventSlim _paused = new();
        private readonly ManualResetEventSlim _resumed = new();
        private readonly ConcurrentQueue<string> _lines = new();

        public bool WaitUntilPaused() => _paused.Wait(WaitLimit);

        public void Resume() => _resumed.Set();

        public bool Logged(Func<string, bool> line) => _lines.Any(line);

        public void Info(string msg) => Write(msg);

        public void MessageIn(SecsMessage msg, int id) => Write($"MessageIn S{msg.S}F{msg.F} {id}");

        public void MessageOut(SecsMessage msg, int id) => Write($"MessageOut S{msg.S}F{msg.F} {id}");

        public void Debug(string msg) => Write(msg);

        public void Warning(string msg) => Write(msg);

        public void Error(string msg) => Write(msg);

        public void Error(string msg, Exception ex) => Write(msg);

        public void Error(string msg, SecsMessage? message, Exception? ex) => Write(msg);

        private void Write(string msg)
        {
            _lines.Enqueue(msg);
            if (msg == pauseAt && !_paused.IsSet)
            {
                _paused.Set();
                _resumed.Wait(WaitLimit);
            }
        }
    }
}
