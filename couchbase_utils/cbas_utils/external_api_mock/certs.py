"""Self-signed certificate generation for the external API mock server.

Two certificates are produced:

* ``valid``    - SAN is the mock's IP address. The PEM doubles as the CA file
                 (a self-signed cert is its own trust anchor) and is the value
                 to use for an HTTP link's ``certificate`` field.
* ``mismatch`` - SAN is a different identity, so a client connecting to the
                 mock's IP address must fail host-name verification.
"""

import ipaddress
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

MISMATCH_DNS_NAME = "mismatch.invalid"
MISMATCH_IP = "192.0.2.1"  # TEST-NET-1, never a real mock address


@dataclass
class CertBundle:
    valid_cert_path: str
    valid_key_path: str
    mismatch_cert_path: str
    mismatch_key_path: str
    valid_pem: str
    mismatch_pem: str


def _make_cert(common_name, ip_addresses, dns_names, days=30):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name(
        [
            x509.NameAttribute(NameOID.COMMON_NAME, common_name),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "TAF external API mock"),
        ]
    )
    now = datetime.now(timezone.utc)
    san = [x509.IPAddress(ipaddress.ip_address(ip)) for ip in ip_addresses]
    san += [x509.DNSName(dns) for dns in dns_names]
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=days))
        .add_extension(x509.SubjectAlternativeName(san), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                key_encipherment=True,
                key_cert_sign=True,
                content_commitment=False,
                data_encipherment=False,
                key_agreement=False,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM).decode()
    key_pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL, serialization.NoEncryption()
    ).decode()
    return cert_pem, key_pem


def _write(path, content, mode=0o644):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "w") as handle:
        handle.write(content)


def generate_cert_bundle(directory, host_ip):
    """Write the valid and mismatch cert/key pairs into ``directory``."""
    os.makedirs(directory, exist_ok=True)
    valid_pem, valid_key = _make_cert(host_ip, [host_ip], [])
    mismatch_pem, mismatch_key = _make_cert(MISMATCH_DNS_NAME, [MISMATCH_IP], [MISMATCH_DNS_NAME])
    paths = {
        "valid_cert_path": os.path.join(directory, "mock-valid.pem"),
        "valid_key_path": os.path.join(directory, "mock-valid.key"),
        "mismatch_cert_path": os.path.join(directory, "mock-mismatch.pem"),
        "mismatch_key_path": os.path.join(directory, "mock-mismatch.key"),
    }
    _write(paths["valid_cert_path"], valid_pem)
    _write(paths["valid_key_path"], valid_key, 0o600)
    _write(paths["mismatch_cert_path"], mismatch_pem)
    _write(paths["mismatch_key_path"], mismatch_key, 0o600)
    return CertBundle(valid_pem=valid_pem, mismatch_pem=mismatch_pem, **paths)
