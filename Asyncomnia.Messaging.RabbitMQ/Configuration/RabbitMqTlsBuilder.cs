using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ;

public sealed class RabbitMqTlsBuilder
{
    internal RabbitMqTlsBuilder(SslOption ssl)
    {
        Ssl = ssl;
    }

    /// <summary>
    /// TLS settings of RabbitMQ.Client: server certificate validation, client certificate, server name, protocol version.
    /// Enabled and ServerName come from the amqps:// connection string, certificate host name mismatch is rejected by default.
    /// </summary>
    public SslOption Ssl { get; }

    internal bool CertificateAuthenticationEnabled { get; private set; }

    /// <summary>
    /// Authenticates with the client certificate (SASL EXTERNAL) instead of user name and password
    /// </summary>
    public RabbitMqTlsBuilder UseCertificateAuthentication()
    {
        CertificateAuthenticationEnabled = true;
        return this;
    }
}