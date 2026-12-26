using CommunityToolkit.HighPerformance.Buffers;
using Microsoft.Extensions.Options;
using PooledAwait;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Versioning;

namespace Secs4Net;

#if NET
[UnsupportedOSPlatform("browser")]
#endif
public sealed class HsmsConnection : ISecsConnection, IAsyncDisposable
{
    public event EventHandler<ConnectionState>? ConnectionChanged;
    public int T5 { get; }
    public int T6 { get; }
    public int T7 { get; }
    public int T8 { get; }
    public int LinkTestInterval { get; }
    public bool LinkTestEnabled
    {
        get => _linkTestEnable;
        set
        {
            if (_linkTestEnable == value)
            {
                return;
            }

            _linkTestEnable = value;
            if (_linkTestEnable)
            {
                _timerLinkTest.Change(0, LinkTestInterval);
            }
            else
            {
                _timerLinkTest.Change(Timeout.Infinite, Timeout.Infinite);
            }
        }
    }
    private bool _linkTestEnable;

    public ConnectionState State
    {
        get => _state;
        private set => _state = value;
    }

    private volatile ConnectionState _state;
    public bool IsActive { get; }
    public IPAddress IpAddress { get; }
    public int Port { get; }

    public string DeviceIpAddress
        => IsActive
        ? IpAddress.ToString()
        : ((IPEndPoint?)_socket?.RemoteEndPoint)?.Address?.ToString() ?? "NA";

    // The current session. Changed, like State, only under _sessionLock; both are volatile because TryGetSelectedSession reads them without it.
    private volatile Socket? _socket;
    private readonly object _sessionLock = new();
    // State changes not reported yet, in the order they happened. Guarded by _sessionLock.
    private readonly Queue<ConnectionState> _unreportedStates = new();
    private bool _reportingStates;
    private const int DisposalNotStarted = 0;
    private const int DisposalComplete = 1;
    private int _disposeStage;

    public bool IsDisposed
        => Interlocked.CompareExchange(ref _disposeStage, DisposalComplete, DisposalComplete) == DisposalComplete;

    private readonly Func<CancellationToken, Task> _startImpl;
    private readonly Action _stopImpl;
    // T7 of the current session, guarded by _sessionLock. Each session has its own timer, so a T7 that fires late ends only its own session.
    private Timer? _timer7;
    private readonly Timer _timer8;
    private readonly Timer _timerLinkTest;
    private readonly ConcurrentDictionary<int, ValueTaskCompletionSource<MessageType>> _replyExpectedMsgs = new();
    private readonly int _socketReceiveBufferSize;
#if !NET
    private readonly byte[] _socketReceiveBuffer;
#endif
    private readonly ISecsGemLogger _logger;
    private readonly PipeDecoder _pipeDecoder;
    private readonly SemaphoreSlim _sendLock = new(initialCount: 1);

    private CancellationToken _stoppingToken;
    private CancellationTokenSource? _cancellationTokenSourceForPipeDecoder;
    private readonly CancellationTokenSource _cancellationSourceForControlMessageProcessing = new();

    public HsmsConnection(IOptions<SecsGemOptions> secsGemOptions, ISecsGemLogger logger)
    {
        var pipe = new Pipe(new PipeOptions(useSynchronizationContext: true));
        _pipeDecoder = new PipeDecoder(pipe.Reader, pipe.Writer);
        _logger = logger;
        var options = secsGemOptions.Value;
        T5 = options.T5;
        T6 = options.T6;
        T7 = options.T7;
        T8 = options.T8;
        LinkTestInterval = options.LinkTestInterval;
        IpAddress = IPAddress.Parse(options.IpAddress);
        Port = options.Port;
        IsActive = options.IsActive;
        _socketReceiveBufferSize = options.SocketReceiveBufferSize;
#if !NET
        _socketReceiveBuffer = new byte[_socketReceiveBufferSize];
#endif

        Task.Run(() => HandleControlMessagesAsync(_cancellationSourceForControlMessageProcessing.Token), _cancellationSourceForControlMessageProcessing.Token);

        _timer8 = new Timer(delegate
        {
            _logger.Error($"T8 Timeout: {T8 / 1000} sec.");
            EndSession(_socket, "T8 timeout");
        }, null, Timeout.Infinite, Timeout.Infinite);

        _timerLinkTest = new Timer(delegate
        {
#if !DISABLE_TIMER
            if (State == ConnectionState.Selected)
            {
                _ = SendLinkTestAsync();
            }

            async FireAndForget SendLinkTestAsync() => await SendControlMessage(MessageType.LinkTestRequest, MessageIdGenerator.NewId(), _socket).ConfigureAwait(false);
#endif
        }, null, Timeout.Infinite, Timeout.Infinite);

        if (IsActive)
        {
            _startImpl = async cancellation =>
            {
                var connected = false;
                do
                {
                    if (IsDisposed)
                    {
                        return;
                    }

                    EnterConnecting();
                    try
                    {
                        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
                        {
                            Blocking = false,
                            ReceiveBufferSize = _socketReceiveBufferSize,
                        };
#if NET
                        await socket.ConnectAsync(IpAddress, Port, cancellation).ConfigureAwait(false);
#else
                        await socket.ConnectAsync(IpAddress, Port).WithCancellation(cancellation).ConfigureAwait(false);
#endif

                        BeginSession(socket);
                        connected = true;
                    }
                    catch (Exception ex) when (!IsDisposed)
                    {
                        _logger.Error(ex.Message);
                        _logger.Info($"Start T5 Timer: {T5 / 1000} sec.");
                        await Task.Delay(T5, cancellation).ConfigureAwait(false);
                    }
                } while (!connected);

                await SendControlMessage(MessageType.SelectRequest, MessageIdGenerator.NewId(), _socket, cancellation).ConfigureAwait(false);
            };

            _stopImpl = delegate { };
        }
        else
        {
            var server = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
            {
                Blocking = false,
            };
            server.Bind(new IPEndPoint(IpAddress, Port));
            server.Listen(0);

            _startImpl = async cancellation =>
            {
                var connected = false;
                do
                {
                    if (IsDisposed)
                    {
                        return;
                    }

                    EnterConnecting();
                    try
                    {
#if NET
                        var socket = await server.AcceptAsync(cancellation).ConfigureAwait(false);
#else
                        var socket = await server.AcceptAsync().WithCancellation(cancellation).ConfigureAwait(false);
#endif
                        socket.Blocking = false;
                        socket.ReceiveBufferSize = _socketReceiveBufferSize;
                        BeginSession(socket);
                        connected = true;
                    }
                    catch (Exception ex) when (!IsDisposed)
                    {
                        _logger.Error(ex.Message);
                        await Task.Delay(2000, cancellation).ConfigureAwait(false);
                    }
                } while (!connected);
            };

            _stopImpl = delegate
            {
                if (IsDisposed)
                {
                    server.Dispose();
                }
            };
        }
    }

    /// <summary>Closes the current session. The caller holds <see cref="_sessionLock"/>.</summary>
    private void Disconnect()
    {
        // Taken out first: from here on there is no current session, whatever the steps below run into.
        var socket = _socket;
        _socket = null;

        StopT7Timer();
        _timer8.Change(Timeout.Infinite, Timeout.Infinite);
        StopPipeDecoder(ref _cancellationTokenSourceForPipeDecoder);
        _stopImpl.Invoke();

        if (socket is null)
        {
            return;
        }

        try
        {
            if (socket.Connected)
            {
                socket.Shutdown(SocketShutdown.Both);
            }
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
        {
            // The peer can reset the connection just before Shutdown runs; the session is over either way.
            _logger.Warning($"Socket shutdown failed: {ex.Message}");
        }
        finally
        {
            socket.Dispose();
        }
    }

    public void Start(CancellationToken cancellation)
    {
        _stoppingToken = cancellation;
        Task.Run(() => _startImpl(cancellation), cancellation);
    }

    private async Task StartPipeDecoderConsumerAsync(Socket session, PipeReader reader, CancellationToken cancellation)
    {
        try
        {
            await _pipeDecoder.StartAsync(reader, session, cancellation).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            if (cancellation.IsCancellationRequested)
            {
                return;
            }
            _logger.Error("Unexpected exception on StartAsyncStreamDecoderAsync", ex);
            EndSession(session, "decoding failed");
        }
        finally
        {
            await reader.CompleteAsync().ConfigureAwait(false);
        }
    }


    private async Task StartPipeDecoderProducerAsync(Socket session, PipeWriter decoderInput, CancellationToken cancellation)
    {
        try
        {
            while (true)
            {
#if NET
                var memory = decoderInput.GetMemory(_socketReceiveBufferSize);
                var count = await session.ReceiveAsync(memory, SocketFlags.None, cancellation).ConfigureAwait(false);
                decoderInput.Advance(count);
                await decoderInput.FlushAsync(cancellation).ConfigureAwait(false);
#else
                var count = await session.ReceiveAsync(new ArraySegment<byte>(_socketReceiveBuffer), SocketFlags.None).WithCancellation(cancellation).ConfigureAwait(false);
                if (count > 0)
                {
                    await decoderInput.WriteAsync(_socketReceiveBuffer.AsMemory()[..count], cancellation).ConfigureAwait(false);
                }
#endif
                if (count == 0)
                {
                    EndSession(session, "the remote side closed the connection");
                    break;
                }
            }
        }
        catch (Exception ex)
        {
            if (cancellation.IsCancellationRequested)
            {
                return;
            }
            _logger.Error("Unhandled exception occurred on PipeDecoder producer", ex);
            EndSession(session, "receiving failed");
        }
        finally
        {
            await decoderInput.CompleteAsync().ConfigureAwait(false);
        }
    }

    private void StopPipeDecoder(ref CancellationTokenSource? cancellationTokenSource)
    {
        if (cancellationTokenSource is { IsCancellationRequested: false })
        {
            cancellationTokenSource.Cancel();
            cancellationTokenSource.Dispose();
            cancellationTokenSource = null;
        }
    }

    public void Reconnect()
        => EndSession(_socket, "Reconnect");

    /// <summary>
    /// Makes <paramref name="session"/> the current session and starts decoding it.
    /// Connected is queued before decoding starts, so it is always reported before Selected.
    /// </summary>
    private void BeginSession(Socket session)
    {
        lock (_sessionLock)
        {
            if (IsDisposed)
            {
                session.Dispose();
                return;
            }

            _socket = session;
            ChangeState(ConnectionState.Connected);

#if !DISABLE_TIMER
            _cancellationTokenSourceForPipeDecoder = new CancellationTokenSource();
            var sessionToken = _cancellationTokenSourceForPipeDecoder.Token;
            // The decoder of the previous session may still be finishing, so each session reads from its own pipe.
            var pipe = new Pipe(new PipeOptions(useSynchronizationContext: true));
            Task.Run(() => StartPipeDecoderConsumerAsync(session, pipe.Reader, sessionToken));
            Task.Run(() => StartPipeDecoderProducerAsync(session, pipe.Writer, sessionToken));
            _logger.Info($"Start T7 Timer: {T7 / 1000} sec.");
            _timer7 = new Timer(_ => OnT7Timeout(session), null, T7, Timeout.Infinite);
#endif
        }

        ReportStateChanges();
    }

    private void OnT7Timeout(Socket session)
    {
        _logger.Error($"T7 Timeout: {T7 / 1000} sec.");
        EndSession(session, "T7 timeout");
    }

    /// <summary>Stops T7 of the current session. The caller holds <see cref="_sessionLock"/>.</summary>
    private void StopT7Timer()
    {
        // A callback that is already running still ends only the session it was started for.
        _timer7?.Dispose();
        _timer7 = null;
    }

    /// <summary>
    /// Closes <paramref name="session"/> and starts waiting for the next one.
    /// The end of one session can be reported by several threads (Separate.req, EOF, T6/T7/T8, send failure, Reconnect),
    /// and a message or timer of the session can be handled after the next session began;
    /// only the first report of the current session is served, so the session is closed once and only one connect/accept loop is started.
    /// </summary>
    /// <param name="reason">What reported the end, for the log.</param>
    private void EndSession(Socket? session, string reason)
    {
        bool alreadyEnded;
        lock (_sessionLock)
        {
            if (IsDisposed || session is null)
            {
                return;
            }

            alreadyEnded = !ReferenceEquals(session, _socket);
            if (!alreadyEnded)
            {
                ChangeState(ConnectionState.Retry);
                Disconnect();
            }
        }

        if (alreadyEnded)
        {
            _logger.Debug($"Ignored the end of a session that has already ended: {reason}.");
            return;
        }

        ReportStateChanges();
        Start(_stoppingToken);
    }

    /// <summary>
    /// Selects <paramref name="session"/> if it is still the current session: the select can finish after the session ended,
    /// for example when the Select.rsp could not be sent. T7 is stopped before Selected is reported.
    /// </summary>
    private void SelectSession(Socket? session)
    {
        lock (_sessionLock)
        {
            if (session is null || !ReferenceEquals(session, _socket))
            {
                return;
            }

            ChangeState(ConnectionState.Selected);
#if !DISABLE_TIMER
            StopT7Timer();
            _logger.Info("Stop T7 Timer");
#endif
        }

        ReportStateChanges();
    }

    /// <summary>The connect/accept loop starts waiting for a session.</summary>
    private void EnterConnecting()
    {
        lock (_sessionLock)
        {
            ChangeState(ConnectionState.Connecting);
        }

        ReportStateChanges();
    }

    /// <summary>
    /// Changes <see cref="State"/> and queues the change for <see cref="ReportStateChanges"/>.
    /// The caller holds <see cref="_sessionLock"/>, so the queue keeps the order in which the state changed.
    /// </summary>
    private void ChangeState(ConnectionState state)
    {
        State = state;
        _unreportedStates.Enqueue(state);
    }

    /// <summary>
    /// The only place that raises <see cref="ConnectionChanged"/>. Call it without holding <see cref="_sessionLock"/>:
    /// a subscriber may wait for another thread, for example a UI thread.
    /// The changes are reported one at a time, in the order they happened; a thread that finds another one reporting
    /// leaves its change to that thread. A failing subscriber is logged and does not stop the session handling.
    /// </summary>
    private void ReportStateChanges()
    {
        lock (_sessionLock)
        {
            if (_reportingStates)
            {
                return;
            }

            _reportingStates = true;
        }

        while (true)
        {
            ConnectionState state;
            lock (_sessionLock)
            {
                if (_unreportedStates.Count == 0)
                {
                    _reportingStates = false;
                    return;
                }

                state = _unreportedStates.Dequeue();
            }

            try
            {
                ConnectionChanged?.Invoke(this, state);
            }
            catch (Exception ex)
            {
                _logger.Error($"A ConnectionChanged subscriber failed on {state}", ex);
            }
        }
    }

    private async Task HandleControlMessagesAsync(CancellationToken cancellation)
    {
        try
        {
            await foreach (var (header, session) in _pipeDecoder.GetControlMessages(cancellation).WithCancellation(cancellation).ConfigureAwait(false))
            {
                await ProcessControlMessageAsync(header, (Socket?)session, cancellation).ConfigureAwait(continueOnCapturedContext: false);
            }
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested) { }
    }

    /// <summary>
    /// Handles a control message for <paramref name="session"/>, the session it was received on.
    /// It may be handled after that session ended; then it is answered nowhere and changes nothing.
    /// </summary>
    private async Task ProcessControlMessageAsync(MessageHeader header, Socket? session, CancellationToken cancellation)
    {
        try
        {
            if ((byte)header.MessageType % 2 == 0)
            {
                if (_replyExpectedMsgs.TryGetValue(header.Id, out var ar))
                {
                    ar.TrySetResult(header.MessageType);
                }
                else
                {
                    _logger.Warning("Received Unexpected Control Message: " + header.MessageType);
                    return;
                }
            }

            _logger.Info("Receive Control message: " + header.MessageType);
            switch (header.MessageType)
            {
                case MessageType.SelectRequest:
                    await SendControlMessage(MessageType.SelectResponse, header.Id, session, cancellation).ConfigureAwait(false);
                    SelectSession(session);
                    break;
                case MessageType.SelectResponse:
                    switch (header.F)
                    {
                        case 0:
                            SelectSession(session);
                            break;
                        case 1:
                            _logger.Error("Communication Already Active.");
                            break;
                        case 2:
                            _logger.Error("Connection Not Ready.");
                            break;
                        case 3:
                            _logger.Error("Connection Exhaust.");
                            break;
                        default:
                            _logger.Error("Connection Status Is Unknown.");
                            break;
                    }
                    break;
                case MessageType.LinkTestRequest:
                    await SendControlMessage(MessageType.LinkTestResponse, header.Id, session, cancellation).ConfigureAwait(false);
                    break;
                case MessageType.SeparateRequest:
                    EndSession(session, "Separate.req");
                    break;
            }
        }
        catch (Exception ex)
        {
            _logger.Error("Unhandled exception occurred when processing control message: " + header.ToString(), ex);
        }
    }

    private static readonly ReadOnlyMemory<byte> ControlMessageLengthBytes = new byte[] { 0, 0, 0, 10 };
    /// <summary>Sends a control message on <paramref name="session"/>; a request is sent on the current session, a response on the session of the request.</summary>
    private async Task SendControlMessage(MessageType msgType, int id, Socket? session, CancellationToken cancellation = default)
    {
        var token = ValueTaskCompletionSource<MessageType>.Create();
        if ((byte)msgType % 2 == 1 && msgType != MessageType.SeparateRequest)
        {
            _replyExpectedMsgs[id] = token;
        }

        try
        {
            var buffer = EncodeControlMessage(msgType, id);
            if (!await SendAsync(buffer, session, cancellation).ConfigureAwait(false))
            {
                _logger.Warning("Control message not sent, its session has ended: " + msgType);
                return;
            }

            _logger.Info("Sent Control Message: " + msgType);
            if (_replyExpectedMsgs.ContainsKey(id))
            {
#if NET
                await token.Task.WaitAsync(TimeSpan.FromMilliseconds(T6), cancellation).ConfigureAwait(false);
#else
                if (await Task.WhenAny(token.Task, Task.Delay(T6, cancellation)).ConfigureAwait(false) != token.Task)
                {
                    _logger.Error($"T6 Timeout[id=0x{id:X8}]: {T6 / 1000} sec.");
                    EndSession(session, "T6 timeout");
                }
#endif
            }
        }
#if NET
        catch (TimeoutException)
        {
            _logger.Error($"T6 Timeout[id=0x{id:X8}]: {T6 / 1000} sec.");
            EndSession(session, "T6 timeout");
        }
#endif
        catch (Exception ex)
        {
            _logger.Error($"Unknown exception occurred when send control messages", ex);
            EndSession(session, "sending a control message failed");
        }
        finally
        {
            _replyExpectedMsgs.TryRemove(id, out _);
        }

        static ReadOnlyMemory<byte> EncodeControlMessage(MessageType msgType, int id)
        {
            var buffer = new MemoryBufferWriter<byte>(new byte[14]);
            buffer.Write(ControlMessageLengthBytes.Span);
            new MessageHeader
            {
                DeviceId = 0xFFFF,
                MessageType = msgType,
                Id = id
            }.EncodeTo(buffer);
            return buffer.WrittenMemory;
        }
    }

    private void StopT8Timer()
    {
        _logger.Debug($"Stop T8 Timer: {T8 / 1000} sec.");
        _timer8.Change(Timeout.Infinite, Timeout.Infinite);
    }

    private void StartT8Timer()
    {
        _logger.Debug($"Start T8 Timer: {T8 / 1000} sec.");
        _timer8.Change(T8, Timeout.Infinite);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeStage, DisposalComplete) != DisposalNotStarted)
        {
            return;
        }

        ConnectionChanged = null;
        if (State == ConnectionState.Selected)
        {
            await SendControlMessage(MessageType.SeparateRequest, MessageIdGenerator.NewId(), _socket).ConfigureAwait(false);
        }

        lock (_sessionLock)
        {
            // Nothing is selected any more. Not reported: the subscribers were removed above.
            State = ConnectionState.Retry;
            Disconnect();
        }

        _cancellationSourceForControlMessageProcessing.Cancel();
        _cancellationSourceForControlMessageProcessing.Dispose();
        _timer8.Dispose();
        _timerLinkTest.Dispose();
    }

    Task<bool> ISecsConnection.SendAsync(ReadOnlyMemory<byte> buffer, object? session, CancellationToken cancellation)
        => SendAsync(buffer, (Socket?)session, cancellation);

    bool ISecsConnection.TryGetSelectedSession(out object? session)
    {
        // Not under _sessionLock: it is held while logging, and a logger may wait for the very thread that is sending, for example a UI thread.
        // An ended session never becomes the current one again, so when _socket is the same before and after, the State between belongs to it.
        var current = _socket;
        session = State is ConnectionState.Selected && ReferenceEquals(current, _socket) ? current : null;
        return session is not null;
    }

    bool ISecsConnection.IsCurrentSession(object? session)
        => session is null || ReferenceEquals(session, _socket);

    /// <summary>
    /// Sends <paramref name="buffer"/> on <paramref name="session"/>, or on the current session when it is <see langword="null"/>.
    /// It goes to that session only: when the session has ended, or there is none, the result is <see langword="false"/> and the next session gets nothing.
    /// When sending fails, the session it was sent on ends, whichever session is current by then.
    /// </summary>
    private async Task<bool> SendAsync(ReadOnlyMemory<byte> buffer, Socket? session, CancellationToken cancellation)
    {
        Socket? target = null;
        try
        {
            await _sendLock.WaitAsync(cancellation).ConfigureAwait(false);
            try
            {
                target = session ?? _socket;
                if (target is null || !ReferenceEquals(target, _socket))
                {
                    return false;
                }

                await SendAllAsync(target, buffer, cancellation).ConfigureAwait(false);
                return true;
            }
            finally
            {
                _sendLock.Release();
            }
        }
        catch (ObjectDisposedException)
        {
            // Only Disconnect disposes the socket of a session: the session ended after the check above.
            return false;
        }
        catch (SocketException)
        {
            EndSession(target, "sending failed");
            throw;
        }
    }

#if NET
    private static async Task SendAllAsync(Socket socket, ReadOnlyMemory<byte> buffer, CancellationToken cancellation)
    {
        do
        {
            var length = await socket.SendAsync(buffer, SocketFlags.None, cancellation).ConfigureAwait(false);
            Debug.WriteLine($"Socket sent {length} bytes.");
            buffer = buffer[length..];
        } while (!buffer.IsEmpty);
    }
#else
    private static async Task SendAllAsync(Socket socket, ReadOnlyMemory<byte> buffer, CancellationToken cancellation)
    {
        if (!System.Runtime.InteropServices.MemoryMarshal.TryGetArray(buffer, out var arr))
        {
            throw new InvalidOperationException();
        }

        do
        {
            var length = await socket.SendAsync(arr, SocketFlags.None).WithCancellation(cancellation).ConfigureAwait(false);
            arr = new ArraySegment<byte>(arr.Array, arr.Offset + length, arr.Count - length);
            Debug.WriteLine($"Socket sent {length} bytes.");
        } while (arr.Count > 0);
    }
#endif

    IAsyncEnumerable<(MessageHeader header, Item? rootItem, object? session)> ISecsConnection.GetDataMessages(CancellationToken cancellation)
        => _pipeDecoder.GetSessionDataMessages(cancellation);
}
