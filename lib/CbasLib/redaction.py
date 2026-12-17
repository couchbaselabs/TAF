SENSITIVE_LINK_FIELDS = frozenset({
    "secretAccessKey", "sessionToken", "accountKey",
    "sharedAccessSignature", "clientSecret", "jsonCredentials",
    "password", "clientKey",
    "clientCertificate", "clientCertificatePassword",
})


def redact(properties):
    """Return a copy of link properties that is safe to log."""
    return {k: "*****" if k in SENSITIVE_LINK_FIELDS and v else v
            for k, v in properties.items()}
