using System.Net.Security;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;

internal static class RabbitMqConnectionFactoryBuilder
{
    public static ConnectionFactory Create(RabbitMqOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var uri = new Uri(options.ConnectionString, UriKind.Absolute);

        var factory = new ConnectionFactory
        {
            Uri = uri,
            // RabbitMQ.Client recovers the connection and its channels.
            AutomaticRecoveryEnabled = true,
            // Topology (queues, bindings, consumers) is NOT recovered by the client:
            // - consumers are restored by RabbitMqSubscriptionConsumer, so there is exactly one place doing it,
            // - recovery would re-declare queues deleted by an administrator, which we never want.
            // All Asyncomnia queues and exchanges are durable, so they survive a broker restart anyway.
            TopologyRecoveryEnabled = false,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5),
            ClientProvidedName = options.ConnectionName
        };

        if (options.Heartbeat is { } heartbeat)
        {
            factory.RequestedHeartbeat = heartbeat;
        }

        if (options.CredentialsProvider is not null)
        {
            if (!string.IsNullOrEmpty(uri.UserInfo))
            {
                throw new InvalidOperationException("RabbitMQ credentials must be defined either in ConnectionString or in CredentialsProvider, not in both.");
            }

            factory.CredentialsProvider = options.CredentialsProvider;
        }

        // RabbitMQ.Client accepts certificate host name mismatch for amqps URIs; require a full match by default.
        // It can still be relaxed explicitly in ConfigureTls.
        factory.Ssl.AcceptablePolicyErrors = SslPolicyErrors.None;

        var tls = new RabbitMqTlsBuilder(factory.Ssl);
        options.ConfigureTls?.Invoke(tls);

        if (tls.CertificateAuthenticationEnabled)
        {
            EnsureCertificateAuthenticationIsPossible(factory.Ssl, uri, options);
            factory.AuthMechanisms = [new ExternalMechanismFactory()];
        }

        return factory;
    }

    // Each node gets its own TLS settings, so the certificate is validated against the node's own host name
    public static IReadOnlyList<AmqpTcpEndpoint> CreateClusterEndpoints(ConnectionFactory factory, IReadOnlyList<string> hosts)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentNullException.ThrowIfNull(hosts);

        // The URI sets ServerName to its host; a different value means an explicit override that applies to all nodes
        var serverNameOverridden = !string.Equals(factory.Ssl.ServerName, factory.HostName, StringComparison.OrdinalIgnoreCase);

        return hosts
            .Select(host => new AmqpTcpEndpoint(host, factory.Port,
                CopySsl(factory.Ssl, serverNameOverridden ? factory.Ssl.ServerName : host)))
            .ToArray();
    }

    private static void EnsureCertificateAuthenticationIsPossible(SslOption ssl, Uri uri, RabbitMqOptions options)
    {
        if (!ssl.Enabled)
        {
            throw new InvalidOperationException("Certificate authentication requires TLS, use the amqps:// scheme in ConnectionString.");
        }

        var hasClientCertificate = ssl.ClientCertificateContext is not null
            || !string.IsNullOrEmpty(ssl.CertPath)
            || ssl.Certs is { Count: > 0 };

        if (!hasClientCertificate)
        {
            throw new InvalidOperationException("Certificate authentication requires a client certificate (Ssl.ClientCertificateContext, Ssl.CertPath or Ssl.Certs).");
        }

        if (!string.IsNullOrEmpty(uri.UserInfo) || options.CredentialsProvider is not null)
        {
            throw new InvalidOperationException("Certificate authentication takes the identity from the client certificate; remove credentials from ConnectionString and CredentialsProvider.");
        }
    }

    private static SslOption CopySsl(SslOption source, string serverName)
    {
        return new SslOption
        {
            Enabled = source.Enabled,
            ServerName = serverName,
            Version = source.Version,
            AcceptablePolicyErrors = source.AcceptablePolicyErrors,
            CheckCertificateRevocation = source.CheckCertificateRevocation,
            CertificateValidationCallback = source.CertificateValidationCallback,
            CertificateSelectionCallback = source.CertificateSelectionCallback,
            ClientCertificateContext = source.ClientCertificateContext,
            CertPath = source.CertPath,
            CertPassphrase = source.CertPassphrase,
            Certs = source.Certs
        };
    }
}