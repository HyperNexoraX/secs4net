using System.Net;

namespace Secs4Net;

public interface ISecsConnection
{
    public event EventHandler<ConnectionState>? ConnectionChanged;

    /// <summary>
    /// Connection state
    /// </summary>
    ConnectionState State { get; }

    /// <summary>
    /// Is Active or Passive mode
    /// </summary>
    bool IsActive { get; }

    /// <summary>
    /// When <see cref="IsActive"/> is <see langword="true"/> the IP address will be treated remote device's IP address, 
    /// opposite the connection will bind on this IP address as Passive mode.
    /// </summary>
    IPAddress IpAddress { get; }

    /// <summary>
    /// When <see cref="IsActive"/> is <see langword="true"/> the port number will be treated remote device's TCP port number, 
    /// opposite the connection will bind on the port number as Passive mode.
    /// </summary>
    int Port { get; }

    /// <summary>
    /// Remote device's IP address.<br/>
    /// In Active mode, it is the same as IPAddress property<br/>
    /// In Passive mode, remote IP Address can be resolved successfully only 
    /// when <see cref="State"/> is <see cref="ConnectionState.Connected"/> or <see cref="ConnectionState.Selected"/>, 
    /// otherwise, return "N/A"
    /// </summary>
    string DeviceIpAddress { get; }
    bool LinkTestEnabled { get; set; }
    void Start(CancellationToken cancellation);
    void Reconnect();

    /// <summary>
    /// Sends <paramref name="buffer"/> on <paramref name="session"/>: the session of the message it answers, or, for a primary message,
    /// the one <see cref="TryGetSelectedSession"/> returned. <see langword="null"/> stands for the current session.
    /// </summary>
    /// <returns><see langword="false"/> when the session has ended before the message was sent; the next session does not get it.</returns>
    internal Task<bool> SendAsync(ReadOnlyMemory<byte> buffer, object? session, CancellationToken cancellationToken);

    /// <summary>
    /// The session a primary message is sent on: the current session, when it is selected. The state and the session are read as one,
    /// so the message cannot end up on a later session that is not selected yet.
    /// </summary>
    /// <returns><see langword="false"/> when no session is selected.</returns>
    internal bool TryGetSelectedSession(out object? session);

    /// <summary>Whether <paramref name="session"/>, taken from a received message, is still the current session; <see langword="null"/> counts as current.</summary>
    internal bool IsCurrentSession(object? session);

    /// <summary>The data messages, each with the session it was received on.</summary>
    internal IAsyncEnumerable<(MessageHeader header, Item? rootItem, object? session)> GetDataMessages(CancellationToken cancellation);
}
