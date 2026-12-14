"""iam-service：身份、RBAC、凭证、审计分级（《05》§1.18）。"""

from iov_sdk.modules.iam.audit import AuditService
from iov_sdk.modules.iam.auth import (
    ChannelCredentials,
    RequestAuthenticator,
    credentials_from,
)
from iov_sdk.modules.iam.certificates import (
    CertificateAuthority,
    DeviceCertificateService,
    ensure_ca_files,
)
from iov_sdk.modules.iam.credentials import CredentialService, credential_status
from iov_sdk.modules.iam.device_access import DeviceAccessService, DevicePrincipal
from iov_sdk.modules.iam.rbac import ALL_PERMISSIONS, RBAC, ROLE_PERMISSIONS, require_permission
from iov_sdk.modules.iam.tokens import TokenVerifier

__all__ = [
    "ALL_PERMISSIONS",
    "RBAC",
    "ROLE_PERMISSIONS",
    "AuditService",
    "CertificateAuthority",
    "ChannelCredentials",
    "CredentialService",
    "DeviceAccessService",
    "DeviceCertificateService",
    "DevicePrincipal",
    "RequestAuthenticator",
    "TokenVerifier",
    "credential_status",
    "credentials_from",
    "ensure_ca_files",
    "require_permission",
]
