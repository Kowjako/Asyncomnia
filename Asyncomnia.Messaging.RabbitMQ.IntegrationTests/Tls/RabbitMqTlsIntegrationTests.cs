using System.Net.Security;
using System.Security.Authentication;
using Asyncomnia.Messaging.RabbitMQ;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;
using Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Tls;

[Collection(RabbitMqTlsCollection.Name)]
public sealed class RabbitMqTlsIntegrationTests(RabbitMqTlsContainerFixture fixture)
{
    [Fact]
    public async Task GetConnectionAsync_WithBrokerSignedByTrustedCustomAuthority_PublishesAndReceivesMessage()
    {
        await using var provider = CreateProvider(
            fixture.ConnectionString(RabbitMqTlsContainerFixture.CertificateHost),
            tls => tls.Ssl.CertificateValidationCallback = fixture.Certificates.TrustAuthority());
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var connection = await provider.GetConnectionAsync(timeout.Token);

        Assert.True(connection.IsOpen);
        Assert.True(connection.Endpoint.Ssl.Enabled);
        await AssertMessageRoundTripAsync(connection, timeout.Token);
    }

    [Fact]
    public async Task GetConnectionAsync_WithBrokerSignedByUntrustedAuthority_RejectsConnection()
    {
        await using var provider = CreateProvider(fixture.ConnectionString(RabbitMqTlsContainerFixture.CertificateHost));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var exception = await Assert.ThrowsAsync<BrokerUnreachableException>(
            async () => await provider.GetConnectionAsync(timeout.Token));

        AssertCausedByTlsHandshake(exception);
    }

    // The broker certificate is issued for "localhost" and the client connects through "127.0.0.1".
    // The test CA chain is accepted on purpose, so the host name is the only remaining TLS error.
    [Fact]
    public async Task GetConnectionAsync_WhenBrokerCertificateIsIssuedForAnotherHost_RejectsConnectionByDefault()
    {
        await using var provider = CreateProvider(
            fixture.ConnectionString(RabbitMqTlsContainerFixture.MismatchedHost),
            tls => tls.Ssl.AcceptablePolicyErrors |= SslPolicyErrors.RemoteCertificateChainErrors);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var exception = await Assert.ThrowsAsync<BrokerUnreachableException>(
            async () => await provider.GetConnectionAsync(timeout.Token));

        AssertCausedByTlsHandshake(exception);
    }

    [Fact]
    public async Task GetConnectionAsync_WhenHostNameMismatchIsExplicitlyAccepted_Connects()
    {
        await using var provider = CreateProvider(
            fixture.ConnectionString(RabbitMqTlsContainerFixture.MismatchedHost),
            tls => tls.Ssl.AcceptablePolicyErrors |=
                SslPolicyErrors.RemoteCertificateChainErrors | SslPolicyErrors.RemoteCertificateNameMismatch);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var connection = await provider.GetConnectionAsync(timeout.Token);

        Assert.True(connection.IsOpen);
    }

    [Fact]
    public async Task GetConnectionAsync_WithCertificateAuthentication_LogsInAsClientCertificateUser()
    {
        await using var provider = CreateProvider(
            fixture.ConnectionString(RabbitMqTlsContainerFixture.CertificateHost, withCredentials: false),
            tls =>
            {
                tls.Ssl.CertificateValidationCallback = fixture.Certificates.TrustAuthority();
                tls.Ssl.ClientCertificateContext = SslStreamCertificateContext.Create(
                    fixture.Certificates.Client,
                    additionalCertificates: null,
                    offline: true);
                tls.UseCertificateAuthentication();
            });
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var connection = await provider.GetConnectionAsync(timeout.Token);

        Assert.True(connection.IsOpen);
        await AssertMessageRoundTripAsync(connection, timeout.Token);
        await Eventually.UntilAsync(
            async () => (await fixture.ListConnectionUsersAsync()).Contains(RabbitMqTlsContainerFixture.ClientCertificateUser),
            TimeSpan.FromSeconds(10),
            "broker should report the connection as logged in by the client certificate user");
    }

    private static RabbitMqConnectionProvider CreateProvider(
        string connectionString,
        Action<RabbitMqTlsBuilder>? configureTls = null)
    {
        var options = new RabbitMqOptions
        {
            ConnectionString = connectionString,
            ConfigureTls = configureTls
        };

        return new RabbitMqConnectionProvider(Options.Create(options));
    }

    private static async Task AssertMessageRoundTripAsync(IConnection connection, CancellationToken token)
    {
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        var queue = await channel.QueueDeclareAsync(
            queue: string.Empty,
            durable: false,
            exclusive: true,
            autoDelete: true,
            arguments: null,
            cancellationToken: token);
        byte[] body = [1, 2, 3];

        await channel.BasicPublishAsync(exchange: string.Empty, routingKey: queue.QueueName, body: body, cancellationToken: token);

        BasicGetResult? result = null;
        await Eventually.UntilAsync(
            async () => (result = await channel.BasicGetAsync(queue.QueueName, autoAck: true, token)) is not null,
            TimeSpan.FromSeconds(10),
            "published message should be delivered over the TLS connection");

        Assert.Equal(body, result!.Body.ToArray());
    }

    private static void AssertCausedByTlsHandshake(Exception exception)
    {
        var causes = new List<Exception>();
        Collect(exception);

        Assert.Contains(causes, cause => cause is AuthenticationException);

        void Collect(Exception current)
        {
            causes.Add(current);

            if (current is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    Collect(inner);
                }
            }
            else if (current.InnerException is not null)
            {
                Collect(current.InnerException);
            }
        }
    }
}
