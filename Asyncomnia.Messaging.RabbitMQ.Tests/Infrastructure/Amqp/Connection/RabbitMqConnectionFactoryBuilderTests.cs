using System.Net.Security;
using System.Reflection;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Asyncomnia.Messaging.RabbitMQ;
using Asyncomnia.Messaging.RabbitMQ.Infrastructure.Amqp.Connection;
using Moq;
using RabbitMQ.Client;

namespace Asyncomnia.Messaging.RabbitMQ.Tests.Infrastructure.Amqp.Connection;

public sealed class RabbitMqConnectionFactoryBuilderTests
{
    [Fact]
    public void Create_WithAmqpsConnectionString_EnablesTlsAndRequiresMatchingHostName()
    {
        var factory = RabbitMqConnectionFactoryBuilder.Create(CreateOptions("amqps://rabbit.example.com/prod"));

        Assert.True(factory.Ssl.Enabled);
        Assert.Equal("rabbit.example.com", factory.Ssl.ServerName);
        Assert.Equal(AmqpTcpEndpoint.DefaultAmqpSslPort, factory.Port);
        Assert.Equal(SslPolicyErrors.None, factory.Ssl.AcceptablePolicyErrors);
    }

    [Fact]
    public void Create_AppliesRecoverySettingsRequiredByAsyncomnia()
    {
        var factory = RabbitMqConnectionFactoryBuilder.Create(CreateOptions());

        Assert.True(factory.AutomaticRecoveryEnabled);
        Assert.False(factory.TopologyRecoveryEnabled);
        Assert.Equal(TimeSpan.FromSeconds(5), factory.NetworkRecoveryInterval);
    }

    [Fact]
    public void Create_WithoutOptionalSettings_KeepsClientDefaults()
    {
        var factory = RabbitMqConnectionFactoryBuilder.Create(CreateOptions());

        Assert.Null(factory.ClientProvidedName);
        Assert.Null(factory.CredentialsProvider);
        Assert.Equal(ConnectionFactory.DefaultHeartbeat, factory.RequestedHeartbeat);
        Assert.Same(ConnectionFactory.DefaultAuthMechanisms, factory.AuthMechanisms);
    }

    [Fact]
    public void Create_AppliesConnectionNameHeartbeatAndCredentialsProvider()
    {
        var credentialsProvider = new Mock<ICredentialsProvider>().Object;
        var options = CreateOptions("amqps://rabbit.example.com/");
        options.ConnectionName = "billing-service";
        options.Heartbeat = TimeSpan.FromSeconds(15);
        options.CredentialsProvider = credentialsProvider;

        var factory = RabbitMqConnectionFactoryBuilder.Create(options);

        Assert.Equal("billing-service", factory.ClientProvidedName);
        Assert.Equal(TimeSpan.FromSeconds(15), factory.RequestedHeartbeat);
        Assert.Same(credentialsProvider, factory.CredentialsProvider);
    }

    [Fact]
    public void Create_WhenCredentialsAreInConnectionStringAndCredentialsProvider_Throws()
    {
        var options = CreateOptions("amqps://user:pass@rabbit.example.com/");
        options.CredentialsProvider = new Mock<ICredentialsProvider>().Object;

        var exception = Assert.Throws<InvalidOperationException>(() => RabbitMqConnectionFactoryBuilder.Create(options));

        Assert.Contains(nameof(RabbitMqOptions.CredentialsProvider), exception.Message);
    }

    [Fact]
    public void Create_AppliesTlsConfigurationToFactory()
    {
        RemoteCertificateValidationCallback validationCallback = (_, _, _, _) => true;
        var options = CreateOptions("amqps://rabbit.example.com/");
        options.ConfigureTls = tls =>
        {
            tls.Ssl.CertificateValidationCallback = validationCallback;
            tls.Ssl.Version = SslProtocols.Tls13;
        };

        var factory = RabbitMqConnectionFactoryBuilder.Create(options);

        Assert.Same(validationCallback, factory.Ssl.CertificateValidationCallback);
        Assert.Equal(SslProtocols.Tls13, factory.Ssl.Version);
    }

    [Fact]
    public void Create_TlsConfiguration_CanExplicitlyAcceptHostNameMismatch()
    {
        var options = CreateOptions("amqps://rabbit.example.com/");
        options.ConfigureTls = tls => tls.Ssl.AcceptablePolicyErrors = SslPolicyErrors.RemoteCertificateNameMismatch;

        var factory = RabbitMqConnectionFactoryBuilder.Create(options);

        Assert.Equal(SslPolicyErrors.RemoteCertificateNameMismatch, factory.Ssl.AcceptablePolicyErrors);
    }

    [Fact]
    public void Create_WithCertificateAuthentication_UsesOnlyExternalMechanism()
    {
        var options = CreateOptions("amqps://rabbit.example.com/");
        options.ConfigureTls = tls =>
        {
            tls.Ssl.CertPath = "client.p12";
            tls.UseCertificateAuthentication();
        };

        var factory = RabbitMqConnectionFactoryBuilder.Create(options);

        Assert.IsType<ExternalMechanismFactory>(Assert.Single(factory.AuthMechanisms));
    }

    [Fact]
    public void Create_WithCertificateAuthenticationWithoutTls_Throws()
    {
        var options = CreateOptions("amqp://rabbit.example.com/");
        options.ConfigureTls = tls =>
        {
            tls.Ssl.CertPath = "client.p12";
            tls.UseCertificateAuthentication();
        };

        var exception = Assert.Throws<InvalidOperationException>(() => RabbitMqConnectionFactoryBuilder.Create(options));

        Assert.Contains("amqps", exception.Message);
    }

    [Fact]
    public void Create_WithCertificateAuthenticationWithoutClientCertificate_Throws()
    {
        var options = CreateOptions("amqps://rabbit.example.com/");
        options.ConfigureTls = tls => tls.UseCertificateAuthentication();

        var exception = Assert.Throws<InvalidOperationException>(() => RabbitMqConnectionFactoryBuilder.Create(options));

        Assert.Contains("client certificate", exception.Message);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void Create_WithCertificateAuthenticationAndCredentials_Throws(bool credentialsInConnectionString, bool credentialsProvider)
    {
        var options = CreateOptions(credentialsInConnectionString
            ? "amqps://user:pass@rabbit.example.com/"
            : "amqps://rabbit.example.com/");
        options.CredentialsProvider = credentialsProvider ? new Mock<ICredentialsProvider>().Object : null;
        options.ConfigureTls = tls =>
        {
            tls.Ssl.CertPath = "client.p12";
            tls.UseCertificateAuthentication();
        };

        var exception = Assert.Throws<InvalidOperationException>(() => RabbitMqConnectionFactoryBuilder.Create(options));

        Assert.Contains("client certificate", exception.Message);
    }

    [Fact]
    public void CreateClusterEndpoints_UsesNodeHostAsServerNameAndPortAndTlsFromConnectionString()
    {
        var factory = RabbitMqConnectionFactoryBuilder.Create(CreateOptions("amqps://rabbit-1.example.com:5679/"));

        var endpoints = RabbitMqConnectionFactoryBuilder.CreateClusterEndpoints(
            factory,
            ["rabbit-1.example.com", "rabbit-2.example.com"]);

        Assert.Collection(
            endpoints,
            endpoint => AssertEndpoint(endpoint, "rabbit-1.example.com"),
            endpoint => AssertEndpoint(endpoint, "rabbit-2.example.com"));
        Assert.NotSame(endpoints[0].Ssl, endpoints[1].Ssl);
        Assert.All(endpoints, endpoint => Assert.NotSame(factory.Ssl, endpoint.Ssl));

        static void AssertEndpoint(AmqpTcpEndpoint endpoint, string host)
        {
            Assert.Equal(host, endpoint.HostName);
            Assert.Equal(5679, endpoint.Port);
            Assert.True(endpoint.Ssl.Enabled);
            Assert.Equal(host, endpoint.Ssl.ServerName);
        }
    }

    [Fact]
    public void CreateClusterEndpoints_WithExplicitServerName_UsesItForAllNodes()
    {
        var options = CreateOptions("amqps://rabbit-1.example.com/");
        options.ConfigureTls = tls => tls.Ssl.ServerName = "rabbit.example.com";
        var factory = RabbitMqConnectionFactoryBuilder.Create(options);

        var endpoints = RabbitMqConnectionFactoryBuilder.CreateClusterEndpoints(
            factory,
            ["rabbit-1.example.com", "rabbit-2.example.com"]);

        Assert.All(endpoints, endpoint => Assert.Equal("rabbit.example.com", endpoint.Ssl.ServerName));
    }

    [Fact]
    public void CreateClusterEndpoints_WithAmqpConnectionString_DoesNotEnableTls()
    {
        var factory = RabbitMqConnectionFactoryBuilder.Create(CreateOptions("amqp://rabbit-1.example.com/"));

        var endpoint = Assert.Single(RabbitMqConnectionFactoryBuilder.CreateClusterEndpoints(factory, ["rabbit-2.example.com"]));

        Assert.False(endpoint.Ssl.Enabled);
        Assert.Equal(factory.Port, endpoint.Port);
    }

    // Guards the per-node copy of SslOption: a TLS setting that is not copied would be silently lost
    // for cluster nodes (e.g. a client certificate), so every public settable property must be copied.
    [Fact]
    public void CreateClusterEndpoints_CopiesEverySslSetting()
    {
        using var key = RSA.Create(2048);
        using var certificate = new CertificateRequest("CN=client", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1)
            .CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        var options = CreateOptions("amqps://rabbit-1.example.com/");
        options.ConfigureTls = tls =>
        {
            tls.Ssl.Version = SslProtocols.Tls13;
            tls.Ssl.AcceptablePolicyErrors = SslPolicyErrors.RemoteCertificateChainErrors;
            tls.Ssl.CheckCertificateRevocation = true;
            tls.Ssl.CertificateValidationCallback = (_, _, _, _) => true;
            tls.Ssl.CertificateSelectionCallback = (_, _, _, _, _) => certificate;
            tls.Ssl.ClientCertificateContext = SslStreamCertificateContext.Create(certificate, null, offline: true);
            tls.Ssl.CertPath = "client.p12";
            tls.Ssl.CertPassphrase = "secret";
            tls.Ssl.Certs = new X509CertificateCollection { certificate };
        };
        var factory = RabbitMqConnectionFactoryBuilder.Create(options);

        var copy = Assert.Single(RabbitMqConnectionFactoryBuilder.CreateClusterEndpoints(factory, ["rabbit-2.example.com"])).Ssl;

        var settableProperties = typeof(SslOption)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(property => property.CanWrite)
            .ToArray();

        // A new SslOption property in RabbitMQ.Client must be added to the copy and to this list
        string[] copiedProperties =
        [
            nameof(SslOption.AcceptablePolicyErrors),
            nameof(SslOption.CertificateSelectionCallback),
            nameof(SslOption.CertificateValidationCallback),
            nameof(SslOption.CertPassphrase),
            nameof(SslOption.CertPath),
            nameof(SslOption.Certs),
            nameof(SslOption.CheckCertificateRevocation),
            nameof(SslOption.ClientCertificateContext),
            nameof(SslOption.Enabled),
            nameof(SslOption.ServerName),
            nameof(SslOption.Version)
        ];

        Assert.Equal(
            copiedProperties.Order(StringComparer.Ordinal),
            settableProperties.Select(property => property.Name).Order(StringComparer.Ordinal));

        foreach (var property in settableProperties.Where(property => property.Name != nameof(SslOption.ServerName)))
        {
            Assert.Equal(property.GetValue(factory.Ssl), property.GetValue(copy));
        }

        Assert.Equal("rabbit-2.example.com", copy.ServerName);
    }

    private static RabbitMqOptions CreateOptions(string connectionString = "amqp://guest:guest@localhost:5672/")
    {
        return new RabbitMqOptions
        {
            ConnectionString = connectionString
        };
    }
}
