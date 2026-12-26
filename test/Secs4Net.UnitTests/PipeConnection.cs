using System;
using System.Collections.Generic;
using System.IO.Pipelines;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

namespace Secs4Net;

public sealed class PipeConnection : ISecsConnection
{
    private readonly SemaphoreSlim _sendLock = new(initialCount: 1);
    private readonly PipeDecoder _decoder;

    public PipeConnection(PipeReader decoderReader, PipeWriter decoderInput)
    {
        _decoder = new PipeDecoder(decoderReader, decoderInput);
    }

    public void Start(CancellationToken cancellation)
        => Task.Run(() => _decoder.StartAsync(cancellation));

    // One pipe for the whole test: there is a single session, and its messages carry no session.
    Task<bool> ISecsConnection.SendAsync(ReadOnlyMemory<byte> source, object? session, CancellationToken cancellation)
        => SendAsync(source, cancellation);

    private async Task<bool> SendAsync(ReadOnlyMemory<byte> source, CancellationToken cancellation)
    {
        await _sendLock.WaitAsync(cancellation).ConfigureAwait(false);
        try
        {
            _ = await _decoder.Input.WriteAsync(source, cancellation).ConfigureAwait(false);
            return true;
        }
        finally
        {
            _sendLock.Release();
        }
    }

    bool ISecsConnection.TryGetSelectedSession(out object? session)
    {
        session = null;
        return true;
    }

    bool ISecsConnection.IsCurrentSession(object? session) => true;

    IAsyncEnumerable<(MessageHeader header, Item? rootItem, object? session)> ISecsConnection.GetDataMessages(CancellationToken cancellation)
        => _decoder.GetSessionDataMessages(cancellation);

    bool ISecsConnection.LinkTestEnabled { get; set; }
    public ConnectionState State { get; } = ConnectionState.Selected;
    bool ISecsConnection.IsActive { get; }
    IPAddress ISecsConnection.IpAddress { get; } = IPAddress.Any;
    int ISecsConnection.Port { get; }
    string ISecsConnection.DeviceIpAddress { get; } = string.Empty;
    void ISecsConnection.Reconnect() { }
    event EventHandler<ConnectionState>? ISecsConnection.ConnectionChanged { add { } remove { } }
}
