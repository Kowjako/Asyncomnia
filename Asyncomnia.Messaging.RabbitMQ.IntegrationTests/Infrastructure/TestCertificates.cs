using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace Asyncomnia.Messaging.RabbitMQ.IntegrationTests.Infrastructure;

// Test PKI generated in memory: a root CA, a server certificate for the broker and a client certificate
// for mutual TLS. Nothing is installed into the machine certificate stores.
internal sealed class TestCertificates : IDisposable
{
    private TestCertificates(X509Certificate2 authority, X509Certificate2 server, X509Certificate2 client)
    {
        Authority = authority;
        Server = server;
        Client = client;
    }

    public X509Certificate2 Authority { get; }

    public X509Certificate2 Server { get; }

    public X509Certificate2 Client { get; }

    public static TestCertificates Create(string serverDnsName, string clientCommonName)
    {
        var notBefore = DateTimeOffset.UtcNow.AddDays(-1);
        var notAfter = DateTimeOffset.UtcNow.AddDays(1);

        using var authorityKey = RSA.Create(2048);
        var authorityRequest = new CertificateRequest(
            "CN=Asyncomnia Test Root CA",
            authorityKey,
            HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1);
        authorityRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        authorityRequest.CertificateExtensions.Add(new X509KeyUsageExtension(
            X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        authorityRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(authorityRequest.PublicKey, false));

        var authority = authorityRequest.CreateSelfSigned(notBefore, notAfter);

        var subjectAlternativeNames = new SubjectAlternativeNameBuilder();
        subjectAlternativeNames.AddDnsName(serverDnsName);

        var server = IssueCertificate(
            authority,
            $"CN={serverDnsName}",
            new Oid("1.3.6.1.5.5.7.3.1", "Server Authentication"),
            subjectAlternativeNames.Build(),
            notBefore,
            notAfter);

        var client = IssueCertificate(
            authority,
            $"CN={clientCommonName}",
            new Oid("1.3.6.1.5.5.7.3.2", "Client Authentication"),
            subjectAlternativeName: null,
            notBefore,
            notAfter);

        return new TestCertificates(authority, server, client);
    }

    // Validates the broker certificate against the test CA only, the host name must still match
    public RemoteCertificateValidationCallback TrustAuthority()
    {
        var authority = Authority;

        return (_, certificate, _, errors) =>
        {
            if (certificate is null ||
                errors.HasFlag(SslPolicyErrors.RemoteCertificateNameMismatch) ||
                errors.HasFlag(SslPolicyErrors.RemoteCertificateNotAvailable))
            {
                return false;
            }

            using var chain = new X509Chain();
            chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
            chain.ChainPolicy.CustomTrustStore.Add(authority);
            chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;

            using var serverCertificate = new X509Certificate2(certificate);
            return chain.Build(serverCertificate);
        };
    }

    public static string ExportPrivateKeyPem(X509Certificate2 certificate)
    {
        using var key = certificate.GetRSAPrivateKey()
            ?? throw new InvalidOperationException("Certificate does not contain an RSA private key.");

        return key.ExportPkcs8PrivateKeyPem();
    }

    public void Dispose()
    {
        Authority.Dispose();
        Server.Dispose();
        Client.Dispose();
    }

    private static X509Certificate2 IssueCertificate(
        X509Certificate2 authority,
        string subject,
        Oid extendedKeyUsage,
        X509Extension? subjectAlternativeName,
        DateTimeOffset notBefore,
        DateTimeOffset notAfter)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest(subject, key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(
            X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([extendedKeyUsage], false));
        request.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(authority, true, false));

        if (subjectAlternativeName is not null)
        {
            request.CertificateExtensions.Add(subjectAlternativeName);
        }

        var serialNumber = RandomNumberGenerator.GetBytes(16);
        serialNumber[0] &= 0x7F;

        using var issued = request.Create(authority, notBefore, notAfter, serialNumber);
        using var withKey = issued.CopyWithPrivateKey(key);

        // Re-import through PKCS#12: on Windows SslStream cannot use certificates with ephemeral private keys
        return X509CertificateLoader.LoadPkcs12(withKey.Export(X509ContentType.Pkcs12), password: null, X509KeyStorageFlags.Exportable);
    }
}
