using CommunityToolkit.HighPerformance.Buffers;
using Microsoft.Extensions.Options;
using PooledAwait;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace Secs4Net;

public interface ISecsGem
{
    ushort DeviceId { get; }

    /// <summary>
    /// Get primary messages from async-stream
    /// </summary>
    /// <param name="cancellation"></param>
    IAsyncEnumerable<PrimaryMessageWrapper> GetPrimaryMessageAsync(CancellationToken cancellation = default);

    /// <summary>
    /// Send a message to device asynchronously and get reply message.
    /// </summary>
    /// <param name="message">primary message</param>
    /// <returns>Secondary message, or null if <paramref name="message" />'s <see cref="SecsMessage.ReplyExpected"/> is <see langword="false" /> </returns>
    Task<SecsMessage> SendAsync(SecsMessage message, CancellationToken cancellation = default);
}

public sealed class SecsGem : ISecsGem, IDisposable
{
    private const int DisposalNotStarted = 0;
    private const int DisposalComplete = 1;
    private int _disposeStage;
    private readonly ISecsGemLogger _logger;
    private readonly ISecsConnection _hsmsConnector;

    public ushort DeviceId { get; }
    public int T3 { get; }

    private readonly Channel<PrimaryMessageWrapper> _primaryMessageChannel = Channel
        .CreateUnbounded<PrimaryMessageWrapper>(new UnboundedChannelOptions
        {
            SingleReader = false,
            SingleWriter = true,
            AllowSynchronousContinuations = false,
        });

    private readonly ConcurrentDictionary<int, (string? messageName, ValueTaskCompletionSource<SecsMessage> completeSource)> _replyExpectedMessages = new();
    private readonly CancellationTokenSource _cancellationSourceForDataMessageProcessing = new();
    private int _recentlyMaxEncodedByteLength;

    public SecsGem(IOptions<SecsGemOptions> secsGemOptions, ISecsConnection hsmsConnector, ISecsGemLogger logger)
    {
        var options = secsGemOptions.Value;
        DeviceId = options.DeviceId;
        T3 = options.T3;
        _recentlyMaxEncodedByteLength = options.EncodeBufferInitialSize;

        _hsmsConnector = hsmsConnector;
        _logger = logger;

        Task.Run(async () =>
        {
            var cancellationToken = _cancellationSourceForDataMessageProcessing.Token;
            await foreach (var (header, rootItem, session) in _hsmsConnector.GetDataMessages(cancellationToken).WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                await ProcessDataMessageAsync(header, rootItem, session, cancellationToken).ConfigureAwait(continueOnCapturedContext: false);
            }
        });
    }

    internal async Task<SecsMessage> SendDataMessageAsync(SecsMessage message, int id, CancellationToken cancellation)
    {
        if (!_hsmsConnector.TryGetSelectedSession(out var session))
        {
            throw new SecsException("Device is not selected");
        }

        var token = ValueTaskCompletionSource<SecsMessage>.Create();
        if (message.ReplyExpected)
        {
            _replyExpectedMessages[id] = (message.Name, token);
        }

        try
        {
            // A primary message is meant for the host that is selected now. When that host leaves while the message waits for its turn,
            // the next host does not get it, and the caller is told, just as when no host is selected.
            if (!await SendMessageAsync(message, id, session, cancellation).ConfigureAwait(false))
            {
                throw new SecsException(message, "The session has ended before the message was sent");
            }

            if (!message.ReplyExpected)
            {
                return null!;
            }

#if NET
            return await token.Task.WaitAsync(TimeSpan.FromMilliseconds(T3), cancellation).ConfigureAwait(false);
#else
            if (await Task.WhenAny(token.Task, Task.Delay(T3, cancellation)).ConfigureAwait(false) != token.Task)
            {
                throw new SecsException(message, Resources.T3Timeout);
            }
            return token.Task.Result;
#endif
        }
#if NET
        catch (TimeoutException)
        {
            _logger.Error($"T3 Timeout[id=0x{id:X8}]: {T3 / 1000} sec.");
            throw new SecsException(message, Resources.T3Timeout);
        }
#endif
        finally
        {
            _replyExpectedMessages.TryRemove(id, out _);
        }
    }

    /// <summary>
    /// Sends a message that answers one received on <paramref name="session"/>, on that session only.
    /// </summary>
    /// <returns><see langword="false"/>, and nothing is sent, when that session has ended.</returns>
    internal Task<bool> SendReplyAsync(SecsMessage message, int id, object? session, CancellationToken cancellation)
        => SendMessageAsync(message, id, session, cancellation);

    /// <summary>
    /// Sends <paramref name="message"/> on <paramref name="session"/>, or on the current session when it is <see langword="null"/>.
    /// A send failure ends the session it was sent on; see <see cref="ISecsConnection.SendAsync"/>.
    /// </summary>
    /// <returns><see langword="false"/>, and nothing is sent, when <paramref name="session"/> has ended.</returns>
    private async Task<bool> SendMessageAsync(SecsMessage message, int id, object? session, CancellationToken cancellation)
    {
        // Checked first: once the session has ended, its answer goes nowhere, whatever state the next session is in.
        if (!_hsmsConnector.IsCurrentSession(session))
        {
            return NotSent();
        }

        if (_hsmsConnector.State != ConnectionState.Selected)
        {
            throw new SecsException("Device is not selected");
        }

        using (var buffer = new ArrayPoolBufferWriter<byte>(initialCapacity: _recentlyMaxEncodedByteLength))
        {
            EncodeMessage(message, id, DeviceId, buffer);
            if (!await _hsmsConnector.SendAsync(buffer.WrittenMemory, session, cancellation).ConfigureAwait(false))
            {
                return NotSent();
            }

            if (buffer.WrittenCount > _recentlyMaxEncodedByteLength)
            {
                _recentlyMaxEncodedByteLength = buffer.WrittenCount;
            }
        }

        _logger.MessageOut(message, id);
        return true;

        bool NotSent()
        {
            _logger.Warning($"Data message not sent, its session has ended: S{message.S}F{message.F} [id=0x{id:X8}]");
            return false;
        }
    }

    public Task<SecsMessage> SendAsync(SecsMessage message, CancellationToken cancellation = default)
        => SendDataMessageAsync(message, MessageIdGenerator.NewId(), cancellation);

    /// <summary>
    /// The primary messages for the application. A message whose session has ended by the time it is taken is dropped:
    /// the host that sent it has left, so its command must not be carried out.
    /// </summary>
    public async IAsyncEnumerable<PrimaryMessageWrapper> GetPrimaryMessageAsync([EnumeratorCancellation] CancellationToken cancellation = default)
    {
        await foreach (var primary in _primaryMessageChannel.Reader.ReadAllAsync(cancellation).ConfigureAwait(false))
        {
            if (!_hsmsConnector.IsCurrentSession(primary.Session))
            {
                _logger.Warning($"Primary message dropped, its session has ended: S{primary.PrimaryMessage.S}F{primary.PrimaryMessage.F} [id=0x{primary.Id:X8}]");
                continue;
            }

            yield return primary;
        }
    }

    private async Task ProcessDataMessageAsync(MessageHeader header, Item? rootItem, object? session, CancellationToken cancellation)
    {
        var msg = new SecsMessage(header.S, header.F, header.ReplyExpected)
        {
            SecsItem = rootItem,
        };

        try
        {
            if (header.DeviceId != DeviceId && header.S != 9 && header.F != 1)
            {
                _logger.MessageIn(msg, header.Id);
                _logger.Warning("Received Unrecognized Device Id Message");
                var headerBytes = new byte[10];
                header.EncodeTo(new MemoryBufferWriter<byte>(headerBytes));
                var s9f1 = new SecsMessage(9, 1, replyExpected: false)
                {
                    Name = "Unrecognized Device Id",
                    SecsItem = Item.B(headerBytes),
                };
                // The S9F1 answers the message, so it goes only to the session the message came from.
                await SendReplyAsync(s9f1, MessageIdGenerator.NewId(), session, cancellation).ConfigureAwait(false);
                return;
            }

            var id = header.Id;
            if (header.F % 2 != 0)
            {
                if (header.S != 9)
                {
                    //Primary message
                    _logger.MessageIn(msg, header.Id);
                    await _primaryMessageChannel.Writer.WriteAsync(new PrimaryMessageWrapper(this, msg, id, session), cancellation).ConfigureAwait(false);
                    return;
                }
                // Error message
                if (rootItem is { Format: not (SecsFormat.List or SecsFormat.ASCII or SecsFormat.JIS8) } dataItem
                    && dataItem.GetMemory<byte>() is { Length: >= 10 } headerBytes)
                {
                    id = BinaryPrimitives.ReadInt32BigEndian(headerBytes.Span.Slice(6, 4));
                }
                else
                {
                    _logger.Warning("Received S9Fy message without primary message's header bytes.");
                }
            }

            // Secondary message
            _logger.MessageIn(msg, id);
            if (_replyExpectedMessages.TryGetValue(id, out var token))
            {
                msg.Name = token.messageName;
                HandleReplyMessage(token.completeSource, msg);
            }
            else
            {
                _logger.Warning($"Received unexpected secondary message[0x{id:X8}]. Maybe T3 timeout.");
            }
        }
        catch (Exception ex)
        {
            if (cancellation.IsCancellationRequested)
            {
                return;
            }
            _logger.Error("Unhandled exception occurred when processing data message", msg, ex);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposeStage, DisposalComplete) != DisposalNotStarted)
        {
            throw new ObjectDisposedException(nameof(SecsGem));
        }

        _cancellationSourceForDataMessageProcessing.Cancel();
        _cancellationSourceForDataMessageProcessing.Dispose();
        _replyExpectedMessages.Clear();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
#if NET 
    public static void EncodeMessage(SecsMessage msg, int id, ushort deviceId, ArrayPoolBufferWriter<byte> buffer)
#else
    public static unsafe void EncodeMessage(SecsMessage msg, int id, ushort deviceId, ArrayPoolBufferWriter<byte> buffer)
#endif
    {
        buffer.GetSpan(14);
        // reserve 4 byte for total length
        buffer.Advance(sizeof(int));
        new MessageHeader
        {
            DeviceId = deviceId,
            ReplyExpected = msg.ReplyExpected,
            S = msg.S,
            F = msg.F,
            MessageType = MessageType.DataMessage,
            Id = id
        }.EncodeTo(buffer);
        msg.SecsItem?.EncodeTo(buffer);

#if NET
        var lengthBytes = MemoryMarshal.CreateSpan(ref MemoryMarshal.GetReference(buffer.WrittenSpan), 4);
#else
        var lengthBytes = new Span<byte>(Unsafe.AsPointer(ref MemoryMarshal.GetReference(buffer.WrittenSpan)), 4);
#endif
        BinaryPrimitives.WriteInt32BigEndian(lengthBytes, buffer.WrittenCount - sizeof(int));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void HandleReplyMessage(ValueTaskCompletionSource<SecsMessage> source, SecsMessage secondaryMessage)
    {
        if (secondaryMessage.F == 0)
        {
            source.TrySetException(new SecsException(secondaryMessage, Resources.SxF0));
            return;
        }

        if (secondaryMessage.S == 9)
        {
            switch (secondaryMessage.F)
            {
                case 1:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F1));
                    break;
                case 3:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F3));
                    break;
                case 5:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F5));
                    break;
                case 7:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F7));
                    break;
                case 9:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F9));
                    break;
                case 11:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F11));
                    break;
                case 13:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F13));
                    break;
                default:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9Fy));
                    break;
            }
            return;
        }

        source.TrySetResult(secondaryMessage);
    }
}
