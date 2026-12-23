using System.Text;
using Testcontainers.RabbitMq;

namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Infrastructure;

// Dedicated broker with a TLS listener signed by an in-memory test CA. It also accepts certificate
// login (SASL EXTERNAL) for a user named after the client certificate common name.
public sealed class RabbitMqTlsContainerFixture : IAsyncLifetime
{
    public const string ClientCertificateUser = "asyncomnia-tls-client";

    // The server certificate is issued for this name only
    public const string CertificateHost = "localhost";

    // Same broker reached through an address that is not in the server certificate
    public const string MismatchedHost = "127.0.0.1";

    private const int AmqpsPort = 5671;
    private const string CertificatesDirectory = "/etc/rabbitmq/certs";

    private static readonly string TlsConfiguration =
        $"""
        listeners.ssl.default = {AmqpsPort}
        ssl_options.cacertfile = {CertificatesDirectory}/ca.pem
        ssl_options.certfile = {CertificatesDirectory}/server.pem
        ssl_options.keyfile = {CertificatesDirectory}/server.key
        ssl_options.verify = verify_peer
        ssl_options.fail_if_no_peer_cert = false
        auth_mechanisms.1 = PLAIN
        auth_mechanisms.2 = AMQPLAIN
        auth_mechanisms.3 = EXTERNAL
        ssl_cert_login_from = common_name
        """;

    private readonly RabbitMqContainer _container;

    public RabbitMqTlsContainerFixture()
    {
        Certificates = TestCertificates.Create(CertificateHost, ClientCertificateUser);

        _container = new Testcontainers.RabbitMq.RabbitMqBuilder("rabbitmq:4.1.8-management-alpine")
            .WithResourceMapping(Encoding.ASCII.GetBytes(Certificates.Authority.ExportCertificatePem()), $"{CertificatesDirectory}/ca.pem")
            .WithResourceMapping(Encoding.ASCII.GetBytes(Certificates.Server.ExportCertificatePem()), $"{CertificatesDirectory}/server.pem")
            .WithResourceMapping(Encoding.ASCII.GetBytes(TestCertificates.ExportPrivateKeyPem(Certificates.Server)), $"{CertificatesDirectory}/server.key")
            .WithResourceMapping(Encoding.UTF8.GetBytes(TlsConfiguration.ReplaceLineEndings("\n")), "/etc/rabbitmq/conf.d/90-asyncomnia-tls.conf")
            .WithResourceMapping(Encoding.UTF8.GetBytes("[rabbitmq_management,rabbitmq_auth_mechanism_ssl]."), "/etc/rabbitmq/enabled_plugins")
            .WithPortBinding(AmqpsPort, true)
            .Build();
    }

    internal TestCertificates Certificates { get; }

    // Credentials of the default user created by Testcontainers
    public string UserInfo => $"{Testcontainers.RabbitMq.RabbitMqBuilder.DefaultUsername}:{Testcontainers.RabbitMq.RabbitMqBuilder.DefaultPassword}";

    public int Port => _container.GetMappedPublicPort(AmqpsPort);

    public async Task InitializeAsync()
    {
        await _container.StartAsync();

        // A user without password, it can log in only with the client certificate (EXTERNAL)
        await RabbitMqCtlAsync("add_user", ClientCertificateUser, Guid.NewGuid().ToString("N"));
        await RabbitMqCtlAsync("clear_password", ClientCertificateUser);
        await RabbitMqCtlAsync("set_permissions", "-p", "/", ClientCertificateUser, ".*", ".*", ".*");
    }

    public async Task DisposeAsync()
    {
        await _container.DisposeAsync();
        Certificates.Dispose();
    }

    public string ConnectionString(string host, bool withCredentials = true)
    {
        return withCredentials
            ? $"amqps://{UserInfo}@{host}:{Port}/"
            : $"amqps://{host}:{Port}/";
    }

    public async Task<string> ListConnectionUsersAsync()
    {
        return await RabbitMqCtlAsync("list_connections", "--silent", "--no-table-headers", "user");
    }

    private async Task<string> RabbitMqCtlAsync(params string[] arguments)
    {
        var result = await _container.ExecAsync(["rabbitmqctl", .. arguments]);

        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"rabbitmqctl {string.Join(' ', arguments)} failed with exit code {result.ExitCode}: {result.Stderr}");
        }

        return result.Stdout;
    }
}

[CollectionDefinition(Name)]
public sealed class RabbitMqTlsCollection : ICollectionFixture<RabbitMqTlsContainerFixture>
{
    public const string Name = "RabbitMQ TLS tests";
}
