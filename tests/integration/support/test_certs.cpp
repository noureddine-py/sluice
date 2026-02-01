#include "integration/support/test_certs.hpp"

#include <memory>

#include <gtest/gtest.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

namespace rivet::test {
namespace {

using Key = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
using Certificate = std::unique_ptr<X509, decltype(&X509_free)>;

Key make_key() {
    return Key(EVP_PKEY_Q_keygen(nullptr, nullptr, "EC", "P-256"), &EVP_PKEY_free);
}

void add_extension(X509* certificate, X509* issuer, int nid, const char* value) {
    X509V3_CTX context;
    X509V3_set_ctx_nodb(&context);
    X509V3_set_ctx(&context, issuer, certificate, nullptr, nullptr, 0);
    X509_EXTENSION* extension = X509V3_EXT_conf_nid(nullptr, &context, nid, value);
    ASSERT_NE(extension, nullptr) << "extension " << nid << " = " << value;
    ASSERT_EQ(X509_add_ext(certificate, extension, -1), 1);
    X509_EXTENSION_free(extension);
}

// `issuer` and `issuer_key` are null for a self-signed certificate.
Certificate make_certificate(EVP_PKEY* key, const std::string& common_name, long serial,
                             X509* issuer, EVP_PKEY* issuer_key, bool is_ca,
                             const std::string& subject_alt_names) {
    Certificate certificate(X509_new(), &X509_free);
    X509* c = certificate.get();
    EXPECT_EQ(X509_set_version(c, X509_VERSION_3), 1);
    ASN1_INTEGER_set(X509_get_serialNumber(c), serial);
    X509_gmtime_adj(X509_getm_notBefore(c), -3600);
    X509_gmtime_adj(X509_getm_notAfter(c), 24L * 3600);
    EXPECT_EQ(X509_set_pubkey(c, key), 1);
    X509_NAME* subject = X509_get_subject_name(c);
    X509_NAME_add_entry_by_txt(subject, "CN", MBSTRING_ASC,
                               reinterpret_cast<const unsigned char*>(common_name.c_str()), -1, -1,
                               0);
    X509* signer = issuer != nullptr ? issuer : c;
    EXPECT_EQ(X509_set_issuer_name(c, X509_get_subject_name(signer)), 1);
    add_extension(c, signer, NID_basic_constraints,
                  is_ca ? "critical,CA:TRUE" : "critical,CA:FALSE");
    add_extension(c, signer, NID_key_usage,
                  is_ca ? "critical,keyCertSign,cRLSign" : "critical,digitalSignature");
    if (!is_ca) {
        add_extension(c, signer, NID_ext_key_usage, "serverAuth");
        add_extension(c, signer, NID_subject_alt_name, subject_alt_names.c_str());
    }
    EXPECT_GT(X509_sign(c, issuer_key != nullptr ? issuer_key : key, EVP_sha256()), 0);
    return certificate;
}

void write_pem(const std::filesystem::path& path, X509* certificate, EVP_PKEY* key) {
    BIO* bio = BIO_new_file(path.c_str(), "w");
    ASSERT_NE(bio, nullptr) << path;
    if (certificate != nullptr) {
        EXPECT_EQ(PEM_write_bio_X509(bio, certificate), 1);
    }
    if (key != nullptr) {
        EXPECT_EQ(PEM_write_bio_PrivateKey(bio, key, nullptr, nullptr, 0, nullptr, nullptr), 1);
    }
    BIO_free(bio);
}

}  // namespace

TestPki make_test_pki(const std::filesystem::path& dir, const std::string& prefix,
                      const std::string& server_host) {
    const Key ca_key = make_key();
    const Key server_key = make_key();
    EXPECT_TRUE(ca_key && server_key);
    const Certificate ca =
        make_certificate(ca_key.get(), prefix + " test CA", 1, nullptr, nullptr, true, "");
    const Certificate server =
        make_certificate(server_key.get(), server_host, 2, ca.get(), ca_key.get(), false,
                         "DNS:" + server_host + ",IP:127.0.0.1");
    TestPki pki{.ca_certificate = dir / (prefix + "-ca.pem"),
                .server_certificate = dir / (prefix + "-server.pem"),
                .server_key = dir / (prefix + "-server-key.pem")};
    write_pem(pki.ca_certificate, ca.get(), nullptr);
    write_pem(pki.server_certificate, server.get(), nullptr);
    write_pem(pki.server_key, nullptr, server_key.get());
    // As a deployment should: the key readable by its owner only.
    std::filesystem::permissions(
        pki.server_key, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    return pki;
}

}  // namespace rivet::test
