import logging
import os
import uuid
from contextlib import contextmanager
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

from couchbase_utils.cloud_provider_utils.cloud_provider_interface import \
    CloudOperationError, CloudProviderInterface
from couchbase_utils.security_utils.credential_store_utils import \
    CredentialStoreUtils


class AWSProvider(CloudProviderInterface):
    def __init__(self, log=None):
        self.log = log if log is not None else logging.getLogger("test")
        self.aws_region = os.getenv("AWS_REGION", "us-east-1")
        self.aws_access_key_id = os.getenv("AWS_ACCESS_KEY_ID")
        self.aws_secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY")
        self._s3_client = None
        self.validate_credentials()

    def validate_credentials(self):
        if not self.aws_access_key_id or not self.aws_secret_access_key:
            raise CloudOperationError("Incomplete AWS credentials")

        # KMS creds fall back to the object-store creds when not set
        # separately, so a single IAM identity with both S3 + KMS permissions
        # can serve both purposes.
        self.aws_kms_region = os.getenv(
            "AWS_KMS_REGION", self.aws_region)
        self.aws_kms_access_key_id = os.getenv(
            "AWS_KMS_ACCESS_KEY_ID", self.aws_access_key_id)
        self.aws_kms_secret_access_key = os.getenv(
            "AWS_KMS_SECRET_ACCESS_KEY", self.aws_secret_access_key)

        self.km_key_url = None
        self._km_key_id = None
        self._km_alias_name = None
        self._km_created_by_us = False
        self._kms_client = self._build_kms_client()

    def get_cbbackupmgr_flags(self, shell=None):
        return (
            "--obj-region {0} --obj-access-key-id {1} "
            "--obj-secret-access-key {2}"
        ).format(self.aws_region, self.aws_access_key_id,
                 self.aws_secret_access_key)

    def get_cbconbk_flags(self, shell=None):
        return self.get_cbbackupmgr_flags(shell)

    def cleanup_for_bkrs(self, s3_path):
        """
        Deletes the directory under the given S3 bucket so it no longer
        exists.

        :param s3_path: e.g. s3://bucket-name/some-dir
        """
        parsed = urlparse(s3_path)
        bucket_name = parsed.netloc
        prefix = "{0}/".format(parsed.path.strip("/"))

        s3_resource = boto3.resource(
            "s3",
            aws_access_key_id=self.aws_access_key_id,
            aws_secret_access_key=self.aws_secret_access_key,
            region_name=self.aws_region)
        s3_resource.Bucket(bucket_name).objects.filter(
            Prefix=prefix).delete()

    def create_credential_store(self, rest, cred_id, username=None,
                                 password=None, description=None,
                                 allowed_services=None, expires_at_ms=None):
        """
        Build an 'aws' Credential Store payload and create it via
        POST /settings/credentials/:id.

        Returns:
            tuple: (status_code, content)
        """
        cs_utils = CredentialStoreUtils()
        payload = cs_utils.build_aws_payload(
            self.aws_access_key_id, self.aws_secret_access_key,
            self.aws_region, description=description,
            allowed_services=allowed_services,
            expires_at_ms=expires_at_ms)
        return cs_utils.create_credential(
            rest, cred_id, payload, username=username, password=password)

    def _client(self):
        if self._s3_client is None:
            self._s3_client = boto3.client(
                "s3",
                aws_access_key_id=self.aws_access_key_id,
                aws_secret_access_key=self.aws_secret_access_key,
                region_name=self.aws_region)
        return self._s3_client

    def bucket_worm_state(self, name):
        """Return {"region", "versioning", "object_lock"} of bucket `name`.

        versioning: "Enabled", "Suspended" or None (never enabled).
        cbbackupmgr needs versioning and Object Lock for --worm.
        """
        client = self._client()
        region = client.get_bucket_location(Bucket=name) \
            .get("LocationConstraint") or "us-east-1"
        versioning = client.get_bucket_versioning(Bucket=name).get("Status")
        try:
            lock = client.get_object_lock_configuration(Bucket=name)[
                "ObjectLockConfiguration"].get("ObjectLockEnabled") == "Enabled"
        except ClientError as error:
            if error.response["Error"]["Code"] != \
                    "ObjectLockConfigurationNotFoundError":
                raise
            lock = False
        return {"region": region, "versioning": versioning,
                "object_lock": lock}

    def list_bucket_keys(self, name, prefix=""):
        """Return sorted object keys in bucket `name` under `prefix`."""
        paginator = self._client().get_paginator("list_objects_v2")
        return sorted(item["Key"]
                      for page in paginator.paginate(Bucket=name, Prefix=prefix)
                      for item in page.get("Contents", []))

    @contextmanager
    def cbbackupmgr_region(self, region):
        """Pass `region` as cbbackupmgr's --obj-region inside the block, for
        a bucket outside AWS_REGION. The boto3 client keeps AWS_REGION."""
        self._client()
        previous, self.aws_region = self.aws_region, region
        try:
            yield
        finally:
            self.aws_region = previous

    def list_objects(self, archive_uri, repo_name, relative_prefix=""):
        location = self._parse_location(archive_uri)
        prefix = self._object_path(location["prefix"], repo_name,
                                   relative_prefix)
        keys = []
        continuation_token = None
        client = self._client()
        while True:
            kwargs = {"Bucket": location["bucket"], "Prefix": prefix}
            if continuation_token:
                kwargs["ContinuationToken"] = continuation_token
            response = client.list_objects_v2(**kwargs)
            keys.extend(item["Key"] for item in response.get("Contents", []))
            if not response.get("IsTruncated"):
                return keys
            continuation_token = response.get("NextContinuationToken")

    def object_exists(self, archive_uri, repo_name, relative_path):
        location = self._parse_location(archive_uri)
        key = self._object_path(location["prefix"], repo_name, relative_path)
        try:
            self._client().head_object(Bucket=location["bucket"], Key=key)
            return True
        except Exception:
            return False

    def read_text(self, archive_uri, repo_name, relative_path):
        location = self._parse_location(archive_uri)
        key = self._object_path(location["prefix"], repo_name, relative_path)
        response = self._client().get_object(Bucket=location["bucket"], Key=key)
        return response["Body"].read().decode("utf-8")

    def get_retention_until(self, archive_uri, repo_name, relative_path):
        location = self._parse_location(archive_uri)
        key = self._object_path(location["prefix"], repo_name, relative_path)
        client = self._client()
        try:
            response = client.get_object_retention(
                Bucket=location["bucket"], Key=key)
            timestamp = self._to_timestamp(
                response.get("Retention", {}).get("RetainUntilDate"))
            if timestamp is not None:
                return timestamp
        except Exception:
            pass
        response = client.head_object(Bucket=location["bucket"], Key=key)
        return self._to_timestamp(response.get("ObjectLockRetainUntilDate"))

    def attempt_overwrite(self, archive_uri, repo_name, relative_path,
                          content="tampered"):
        location = self._parse_location(archive_uri)
        key = self._object_path(location["prefix"], repo_name, relative_path)
        try:
            self._client().put_object(Bucket=location["bucket"], Key=key,
                                      Body=content.encode("utf-8"))
        except Exception as error:
            return False, str(error)
        return True, "overwrite succeeded"

    def delete_object(self, archive_uri, repo_name, relative_path):
        location = self._parse_location(archive_uri)
        key = self._object_path(location["prefix"], repo_name, relative_path)
        try:
            self._client().delete_object(Bucket=location["bucket"], Key=key)
        except Exception as error:
            return False, str(error)
        return True, "delete succeeded"

    def list_object_versions(self, archive_uri, repo_name, relative_path):
        location = self._parse_location(archive_uri)
        key = self._object_path(location["prefix"], repo_name, relative_path)
        versions = []
        kwargs = {"Bucket": location["bucket"], "Prefix": key}
        client = self._client()
        while True:
            response = client.list_object_versions(**kwargs)
            for item in response.get("Versions", []):
                if item.get("Key") == key:
                    versions.append({
                        "version_id": item.get("VersionId"),
                        "is_latest": item.get("IsLatest", False),
                        "delete_marker": False,
                    })
            for item in response.get("DeleteMarkers", []):
                if item.get("Key") == key:
                    versions.append({
                        "version_id": item.get("VersionId"),
                        "is_latest": item.get("IsLatest", False),
                        "delete_marker": True,
                    })
            if not response.get("IsTruncated"):
                return versions
            kwargs["KeyMarker"] = response.get("NextKeyMarker")
            kwargs["VersionIdMarker"] = response.get("NextVersionIdMarker")

    def delete_noncurrent_versions(self, archive_uri, repo_name,
                                   relative_path):
        """Delete every noncurrent version of an object, as a
        NoncurrentVersionExpiration lifecycle rule would.

        Return (versions deleted, [errors]); a WORM-locked version fails.
        """
        location = self._parse_location(archive_uri)
        key = self._object_path(location["prefix"], repo_name, relative_path)
        deleted, errors = 0, []
        for version in self.list_object_versions(archive_uri, repo_name,
                                                 relative_path):
            if version["is_latest"]:
                continue
            try:
                self._client().delete_object(
                    Bucket=location["bucket"], Key=key,
                    VersionId=version["version_id"])
                deleted += 1
            except ClientError as error:
                errors.append(f"{version['version_id']}: {error}")
        return deleted, errors

    def _build_kms_client(self):
        return boto3.client(
            "kms",
            aws_access_key_id=self.aws_kms_access_key_id,
            aws_secret_access_key=self.aws_kms_secret_access_key,
            region_name=self.aws_kms_region)

    def create_kms_key(self, alias=None):
        if alias:
            alias_name = alias if alias.startswith("alias/") else \
                "alias/{0}".format(alias)
            resp = self._kms_client.describe_key(KeyId=alias_name)
            self._km_key_id = resp["KeyMetadata"]["KeyId"]
            self._km_alias_name = alias_name
            self._km_created_by_us = False
        else:
            key = self._kms_client.create_key(
                Description="TAF contbk EaR test key",
                KeyUsage="ENCRYPT_DECRYPT",
                KeySpec="SYMMETRIC_DEFAULT")
            self._km_key_id = key["KeyMetadata"]["KeyId"]
            self._km_alias_name = "alias/contbk-taf-{0}".format(uuid.uuid4())
            self._kms_client.create_alias(
                AliasName=self._km_alias_name,
                TargetKeyId=self._km_key_id)
            self._km_created_by_us = True

        self.km_key_url = "awskms://{0}".format(self._km_alias_name)
        return self.km_key_url

    def delete_kms_key(self, key_url=None):
        if key_url is None:
            key_url = self.km_key_url
        if not key_url or not self._km_created_by_us:
            return
        key_id = self._km_key_id
        alias_name = self._km_alias_name

        try:
            self._kms_client.delete_alias(AliasName=alias_name)
        except ClientError as e:
            # NotFoundException here is expected if the alias was already
            # cleaned up on a prior run; other codes are worth surfacing.
            code = e.response.get("Error", {}).get("Code", "")
            if code == "NotFoundException":
                self.log.info(
                    f"AWS KMS delete_alias({alias_name}): alias not found "
                    f"— safe to ignore on cleanup path.")
            else:
                self.log.warning(
                    f"AWS KMS delete_alias({alias_name}) failed [{code}]: "
                    f"{e}. Alias may be orphaned; the underlying key "
                    f"deletion is still attempted below.")
        except Exception as e:
            self.log.warning(
                f"AWS KMS delete_alias({alias_name}) raised unexpected: "
                f"{e}. Continuing to schedule key deletion.")

        try:
            self._kms_client.schedule_key_deletion(
                KeyId=key_id, PendingWindowInDays=7)
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            self.log.error(
                f"AWS KMS schedule_key_deletion({key_id}) failed [{code}]: "
                f"{e}. Key must be manually deleted from the AWS console.")
        except Exception as e:
            self.log.error(
                f"AWS KMS schedule_key_deletion({key_id}) raised "
                f"unexpected: {e}. Key must be manually deleted from the "
                f"AWS console.")

        self.km_key_url = None
        self._km_key_id = None
        self._km_alias_name = None
        self._km_created_by_us = False

    def get_km_flags(self, shell=None):
        if not self.km_key_url:
            raise RuntimeError(
                "AWSProvider.get_km_flags called before a key URL was set. "
                "Call create_kms_key() or set_km_key() first.")
        return (
            "--km-region {0} --km-access-key-id {1} "
            "--km-secret-access-key {2} --km-key-url {3}"
        ).format(self.aws_kms_region, self.aws_kms_access_key_id,
                 self.aws_kms_secret_access_key, self.km_key_url)

    def set_km_key(self, key_url):
        # Parse `awskms://<remainder>` where remainder is one of:
        #   alias/<name>            → alias reference
        #   <uuid key-id>           → raw key id
        #   arn:aws:kms:<region>:<account>:key/<uuid>
        #                           → full ARN
        # Populate _km_alias_name only for the alias form; use _km_key_id for
        # the other two (both are accepted as KeyId by the boto3 KMS API).
        self.km_key_url = key_url
        self._km_alias_name = None
        self._km_key_id = None
        if key_url and key_url.startswith("awskms://"):
            remainder = key_url[len("awskms://"):]
            if remainder.startswith("alias/"):
                self._km_alias_name = remainder
            else:
                self._km_key_id = remainder
        self._km_created_by_us = False
