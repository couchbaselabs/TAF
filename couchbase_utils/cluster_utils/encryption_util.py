import json
import time
import uuid
from datetime import datetime, timedelta

from common_lib import sleep
from global_vars import logger
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from membase.api.rest_client import RestConnection
from shell_util.remote_connection import RemoteMachineShellConnection


class EncryptionUtil:
    def __init__(self, task_manager):
        self.log = logger.get("test")

    @staticmethod
    def generate_random_name(prefix, length=8):
        suffix = str(uuid.uuid4()).replace('-', '')[:length]
        return prefix + suffix

    @staticmethod
    def create_gcp_kms_params(name="GcpKmsKey",
                              keyResourceId=None,
                              credentialsFile=None,
                              usage=None):
        """
        Helper to create params for GCP KMS symmetric key secret creation.
        :param name: Name of the secret
        :param keyResourceId: GCP KMS key resource ID
        :param credentialsFile: Path to GCP credentials file
        :param usage: List of usages (default: all supported)
        :return: dict suitable for POST /settings/encryptionKeys
        """
        if usage is None:
            usage = [
                "KEK-encryption",
                "bucket-encryption",
                "config-encryption",
                "log-encryption",
                "audit-encryption"
            ]
        if not keyResourceId or not credentialsFile:
            raise ValueError("keyResourceId and credentialsFile are required for GCP KMS secret")
        data = {
            "keyResourceId": keyResourceId,
            "credentialsFile": credentialsFile
        }
        params = {
            "name": name,
            "type": "gcpkms-symmetric-key",
            "usage": usage,
            "data": data
        }
        return params

    @staticmethod
    def create_azure_kms_params(name="AzureKmsKey",
                                keyURL=None,
                                encryptionAlgorithm="RSAOAEP256",
                                credentialsChain="defaultCredentialsChain",
                                reqTimeoutMs=5000,
                                usage=None):
        """
        Helper to create params for Azure KMS key secret creation.
        :param name: Name of the secret
        :param keyURL: Azure Key Vault key URL
        :param encryptionAlgorithm: Algorithm to use (default: RSAOAEP256)
        :param credentialsChain: Credentials chain (default: defaultCredentialsChain)
        :param reqTimeoutMs: Request timeout in ms (default: 5000)
        :param usage: List of usages (default: all supported)
        :return: dict suitable for POST /settings/encryptionKeys
        """
        if usage is None:
            usage = [
                "KEK-encryption",
                "bucket-encryption",
                "config-encryption",
                "log-encryption",
                "audit-encryption"
            ]
        if not keyURL:
            raise ValueError("keyURL is required for Azure KMS secret")
        data = {
            "keyURL": keyURL,
            "encryptionAlgorithm": encryptionAlgorithm,
            "credentialsChain": credentialsChain,
            "reqTimeoutMs": reqTimeoutMs
        }
        params = {
            "name": name,
            "type": "azurekms-key",
            "usage": usage,
            "data": data
        }
        return params

    @staticmethod
    def create_hashicorp_kms_params(name="HashicorpKmsKey",
                                    host=None,
                                    port=8200,
                                    keyName=None,
                                    keyPath=None,
                                    certPath=None,
                                    keyPassphrase=None,
                                    caSelection="skipServerCertVerification",
                                    encryptWith="nodeSecretManager",
                                    usage=None):
        """
        Helper to create params for HashiCorp Vault KMS key secret creation.
        :param name: Name of the secret
        :param host: HashiCorp Vault host address
        :param port: HashiCorp Vault port (default: 8200)
        :param keyName: Name of the transit key in Vault
        :param keyPath: Path to client private key file
        :param certPath: Path to client certificate file
        :param keyPassphrase: Passphrase for the client private key (required)
        :param caSelection: CA selection mode (default: useCbCa)
        :param encryptWith: Encryption method (default: nodeSecretManager)
        :param usage: List of usages (default: all supported)
        :return: dict suitable for POST /settings/encryptionKeys
        """
        if usage is None:
            usage = [
                "KEK-encryption",
                "bucket-encryption",
                "config-encryption",
                "log-encryption",
                "audit-encryption",
                "other-encryption"
            ]
        if not host or not keyName:
            raise ValueError("host and keyName are required for HashiCorp KMS secret")
        if not keyPath or not certPath:
            raise ValueError("keyPath and certPath are required for HashiCorp KMS secret")
        if keyPassphrase is None:
            raise ValueError("keyPassphrase is required for HashiCorp KMS secret")

        keyURL = "https://{}:{}/{}".format(host, port, keyName)
        data = {
            "keyURL": keyURL,
            "keyPath": keyPath,
            "certPath": certPath,
            "keyPassphrase": keyPassphrase,
            "caSelection": caSelection,
            "encryptWith": encryptWith
        }
        params = {
            "name": name,
            "type": "hashikms-key",
            "usage": usage,
            "data": data
        }
        return params

    @staticmethod
    def create_secret_params(secret_type="cb-server-managed-aes-key-256",
                             name="Default secret", usage=None,
                             autoRotation=True, rotationIntervalInDays=60,
                             rotationIntervalInSeconds=None, keyARN=None,
                             region=None, useIMDS=None, credentialsFile=None,
                             configFile=None, profile=None,
                             caSelection=None, reqTimeoutMs=None,
                             encryptionApproach=None, encryptWith=None,
                             encryptWithKeyId=None, activeKey=None,
                             keyPath=None, certPath=None, keyPassphrase=None,
                             host=None, port=None):
        if usage is None:
            usage = ["bucket-encryption"]

        data = {}
        if host is None:
            data = {
                "autoRotation": autoRotation,
                "rotationIntervalInDays": rotationIntervalInDays
            }

            if rotationIntervalInSeconds is not None:
                data["nextRotationTime"] = (datetime.utcnow() + timedelta(
                    seconds=rotationIntervalInSeconds)).isoformat() + "Z"
            else:
                data["nextRotationTime"] = (datetime.utcnow() + timedelta(
                    days=rotationIntervalInDays)).isoformat() + "Z"

        if keyARN is not None:
            data["keyARN"] = keyARN
        if region is not None:
            data["region"] = region
        if useIMDS is not None:
            data["useIMDS"] = useIMDS
        if credentialsFile is not None:
            data["credentialsFile"] = credentialsFile
        if configFile is not None:
            data["configFile"] = configFile
        if profile is not None:
            data["profile"] = profile

        if caSelection is not None:
            data["caSelection"] = caSelection
        if reqTimeoutMs is not None:
            data["reqTimeoutMs"] = reqTimeoutMs
        if encryptionApproach is not None:
            data["encryptionApproach"] = encryptionApproach
        if encryptWith is not None:
            data["encryptWith"] = encryptWith
        if encryptWithKeyId is not None:
            data["encryptWithKeyId"] = encryptWithKeyId
        if activeKey is not None:
            data["activeKey"] = activeKey
        if keyPath is not None:
            data["keyPath"] = keyPath
        if certPath is not None:
            data["certPath"] = certPath
        if keyPassphrase is not None:
            data["keyPassphrase"] = keyPassphrase
        if host is not None:
            data["host"] = host
        if port is not None:
            data["port"] = port

        params = {
            "type": secret_type,
            "name": name,
            "usage": usage,
            "data": data
        }
        return params

    def bypass_encryption_restrictions(self, server):
        rest = RestConnection(server)
        status, content = rest.diag_eval("ns_config:set(test_bypass_encr_cfg_restrictions, true).")
        self.log.info("Bypassed encryption restrictions. Status: {0}, Output: {1}".format(status, content))
        return status, content

    def grep_doc_ids_in_data_path(self, kv_nodes, doc_id):
        """
        Grep for 'doc_id' as plain text under the data path of each kv node.
        :return: dict of {node_ip: [matching_file_path, ...]}. An empty list
                 means the doc_id was not found unencrypted on that node.
        """
        matches = dict()
        for node in kv_nodes:
            shell = RemoteMachineShellConnection(node)
            try:
                node_config = RestConnection(node).get_nodes_self_unparsed()
                data_path = node_config['storage']['hdd'][0]['path']
                command = "grep -rla '{}' {}".format(doc_id, data_path)
                output, error, exit_code = shell.execute_command(
                    command, get_exit_code=True)
                # grep exits 1 when there is simply no match, which is a
                # valid outcome here. Anything else is a real failure.
                if exit_code not in [0, 1]:
                    raise AssertionError(
                        "%s: '%s' failed with exit_code=%s, stderr=%s"
                        % (node.ip, command, exit_code, error[:5]))
                self.log.debug("%s - '%s' matched %d file(s), exit_code=%s"
                               % (node.ip, command, len(output), exit_code))
                matches[node.ip] = output
            finally:
                shell.disconnect()
        return matches

    def wait_for_bucket_data_encrypted(self, bucket_helper, bucket,
                                       timeout=900):
        """
        Poll encryptionAtRestInfo.dataStatus until the bucket reports that
        all of its on-disk data has been encrypted.
        """
        end_time = time.time() + timeout
        data_status = None
        while time.time() < end_time:
            bucket_info = bucket_helper.get_buckets_json(bucket.name)
            encryption_info = bucket_info["encryptionAtRestInfo"]
            data_status = encryption_info["dataStatus"]
            if encryption_info["issues"] != []:
                raise AssertionError(
                    "%s: Encryption issues reported: %s"
                    % (bucket.name, encryption_info["issues"]))
            if data_status == "encrypted":
                self.log.info("%s - dataStatus=encrypted, dekNumber=%s"
                              % (bucket.name, encryption_info["dekNumber"]))
                return
            sleep(10, "%s - dataStatus=%s, waiting for 'encrypted'"
                      % (bucket.name, data_status))
        raise AssertionError("%s: dataStatus stuck at '%s' after %s seconds"
                             % (bucket.name, data_status, timeout))

    def set_encryption_ids(self, test_obj, encryption_result):
        """Set the returned encryption IDs back to test_obj"""
        if 'KMIP_id' in encryption_result and encryption_result['KMIP_id'] is not None:
            test_obj.KMIP_id = encryption_result['KMIP_id']
        if 'encryption_at_rest_id' in encryption_result and encryption_result['encryption_at_rest_id'] is not None:
            test_obj.encryption_at_rest_id = encryption_result['encryption_at_rest_id']
        if 'config_encryption_at_rest_id' in encryption_result and encryption_result['config_encryption_at_rest_id'] is not None:
            test_obj.config_encryption_at_rest_id = encryption_result['config_encryption_at_rest_id']
        if 'log_encryption_at_rest_id' in encryption_result and encryption_result['log_encryption_at_rest_id'] is not None:
            test_obj.log_encryption_at_rest_id = encryption_result['log_encryption_at_rest_id']
        if 'audit_encryption_at_rest_id' in encryption_result and encryption_result['audit_encryption_at_rest_id'] is not None:
            test_obj.audit_encryption_at_rest_id = encryption_result['audit_encryption_at_rest_id']
        if encryption_result.get('other_encryption_at_rest_id') is not None:
            test_obj.other_encryption_at_rest_id = \
                encryption_result['other_encryption_at_rest_id']

    def setup_encryption_at_rest(self, cluster_master, bypass_encryption_func,
                                 create_KMIP_secret=False, enable_encryption_at_rest=False,
                                 enable_config_encryption_at_rest=False, enable_log_encryption_at_rest=False,
                                 enable_audit_encryption_at_rest=False, secret_rotation_interval=None,
                                 kmip_key_uuid=None, client_certs_path=None, KMIP_pkcs8_file_name=None,
                                 KMIP_cert_file_name=None, private_key_passphrase=None, kmip_host_name=None,
                                 KMIP_for_config_encryption=False, config_dekLifetime=None,
                                 config_dekRotationInterval=None, KMIP_for_log_encryption=False,
                                 log_dekLifetime=None, log_dekRotationInterval=None,
                                 KMIP_for_audit_encryption=False, audit_dekLifetime=None,
                                 audit_dekRotationInterval=None,
                                 enable_other_encryption_at_rest=False,
                                 other_dekLifetime=None,
                                 other_dekRotationInterval=None):
        result = {}
        rest = RestConnection(cluster_master)
        bypass_encryption_func()

        if create_KMIP_secret:
            params = EncryptionUtil.create_secret_params(
                name=EncryptionUtil.generate_random_name("kmip"),
                secret_type="kmip-aes-key-256",
                usage=["KEK-encryption", "bucket-encryption", "config-encryption", "log-encryption",
                       "audit-encryption"],
                caSelection="useSysAndCbCa", reqTimeoutMs=5000, encryptionApproach="useGet",
                encryptWith="nodeSecretManager", encryptWithKeyId=-1,
                activeKey={"kmipId": kmip_key_uuid},
                keyPath=client_certs_path + KMIP_pkcs8_file_name,
                certPath=client_certs_path + KMIP_cert_file_name,
                keyPassphrase=private_key_passphrase,
                host=kmip_host_name, port=5696
            )
            status, response = rest.create_secret(params)
            response_dict = json.loads(response)
            result['KMIP_id'] = response_dict.get('id')

        if enable_encryption_at_rest:
            self.log.info("Initializing encryption at rest")
            log_params = EncryptionUtil.create_secret_params(
                name=EncryptionUtil.generate_random_name("EncryptionSecret"),
                rotationIntervalInSeconds=secret_rotation_interval
            )
            self.log.info("Log Params: {}".format(log_params))
            status, response = rest.create_secret(log_params)
            response_dict = json.loads(response)
            result['encryption_at_rest_id'] = response_dict.get('id')
            self.log.info("Encryption at rest ID: {0}".format(result['encryption_at_rest_id']))

        if enable_config_encryption_at_rest:
            self.log.info("Initializing config encryption at rest")
            log_params = EncryptionUtil.create_secret_params(
                name=EncryptionUtil.generate_random_name("ConfigEncryptionSecret"),
                usage=["config-encryption"],
                rotationIntervalInSeconds=secret_rotation_interval
            )
            self.log.info("Config Log Params: {}".format(log_params))
            status, response = rest.create_secret(log_params)
            response_dict = json.loads(response)
            config_encryption_at_rest_id = response_dict.get('id')
            if KMIP_for_config_encryption:
                config_encryption_at_rest_id = result.get('KMIP_id')
            result['config_encryption_at_rest_id'] = config_encryption_at_rest_id
            self.log.info("Config encryption at rest ID: {0}".format(config_encryption_at_rest_id))
            valid_params = {
                "config.encryptionMethod": "encryptionKey",
                "config.encryptionKeyId": config_encryption_at_rest_id
            }
            if config_dekLifetime is not None:
                valid_params["config.dekLifetime"] = config_dekLifetime
            if config_dekRotationInterval is not None:
                valid_params["config.dekRotationInterval"] = config_dekRotationInterval
            status, response = rest.configure_encryption_at_rest(valid_params)
            self.log.info("Config encryption at rest status: {0}".format(status))
            if not status:
                raise Exception("Failed to enable config encryption values: {0}".format(response))

        if enable_log_encryption_at_rest:
            self.log.info("Initializing log encryption at rest")
            log_params = EncryptionUtil.create_secret_params(
                name=EncryptionUtil.generate_random_name("LogEncryptionSecret"),
                usage=["log-encryption"],
                rotationIntervalInSeconds=secret_rotation_interval
            )
            self.log.info("Log Log Params: {}".format(log_params))
            status, response = rest.create_secret(log_params)
            response_dict = json.loads(response)
            log_encryption_at_rest_id = response_dict.get('id')
            if KMIP_for_log_encryption:
                log_encryption_at_rest_id = result.get('KMIP_id')
            result['log_encryption_at_rest_id'] = log_encryption_at_rest_id
            self.log.info("Log encryption at rest ID: {0}".format(log_encryption_at_rest_id))
            valid_params = {
                "log.encryptionMethod": "encryptionKey",
                "log.encryptionKeyId": log_encryption_at_rest_id
            }
            if log_dekLifetime is not None:
                valid_params["log.dekLifetime"] = log_dekLifetime
            if log_dekRotationInterval is not None:
                valid_params["log.dekRotationInterval"] = log_dekRotationInterval
            status, response = rest.configure_encryption_at_rest(valid_params)
            self.log.info("Log encryption at rest status: {0}".format(status))
            if not status:
                raise Exception("Failed to set valid log encryption values: {0}".format(response))

        if enable_audit_encryption_at_rest:
            self.log.info("Initializing audit encryption at rest")
            log_params = EncryptionUtil.create_secret_params(
                name=EncryptionUtil.generate_random_name("AuditEncryptionSecret"),
                usage=["audit-encryption"],
                rotationIntervalInSeconds=secret_rotation_interval
            )
            self.log.info("Audit Log Log Params: {}".format(log_params))
            status, response = rest.create_secret(log_params)
            response_dict = json.loads(response)
            audit_encryption_at_rest_id = response_dict.get('id')
            if KMIP_for_audit_encryption:
                audit_encryption_at_rest_id = result.get('KMIP_id')
            result['audit_encryption_at_rest_id'] = audit_encryption_at_rest_id
            self.log.info("Audit encryption at rest ID: {0}".format(audit_encryption_at_rest_id))
            valid_params = {
                "audit.encryptionMethod": "encryptionKey",
                "audit.encryptionKeyId": audit_encryption_at_rest_id
            }
            if audit_dekLifetime is not None:
                valid_params["audit.dekLifetime"] = audit_dekLifetime
            if audit_dekRotationInterval is not None:
                valid_params["audit.dekRotationInterval"] = audit_dekRotationInterval
            status, response = rest.configure_encryption_at_rest(valid_params)
            self.log.info("Audit encryption at rest status: {0}".format(status))
            if not status:
                raise Exception("Failed to set valid Audit encryption values: {0}".format(response))

        if enable_other_encryption_at_rest:
            self.log.info("Initializing other encryption at rest")
            secret_params = EncryptionUtil.create_secret_params(
                name=EncryptionUtil.generate_random_name(
                    "OtherEncryptionSecret"),
                usage=["other-encryption"],
                rotationIntervalInSeconds=secret_rotation_interval
            )
            status, response = rest.create_secret(secret_params)
            if not status:
                raise Exception("Failed to create the other encryption "
                                "secret: {0}".format(response))
            other_encryption_at_rest_id = json.loads(response).get('id')
            result['other_encryption_at_rest_id'] = \
                other_encryption_at_rest_id
            self.log.info("Other encryption at rest ID: {0}".format(
                other_encryption_at_rest_id))
            # Unlike config/log/audit, "other" is its own sub-resource:
            # fields take no "<type>." prefix
            valid_params = {
                "encryptionMethod": "encryptionKey",
                "encryptionKeyId": other_encryption_at_rest_id
            }
            if other_dekLifetime is not None:
                valid_params["dekLifetime"] = other_dekLifetime
            if other_dekRotationInterval is not None:
                valid_params["dekRotationInterval"] = other_dekRotationInterval
            status, response = rest.configure_other_encryption_at_rest(
                valid_params)
            self.log.info("Other encryption at rest status: {0}".format(
                status))
            if not status:
                raise Exception("Failed to set valid other encryption "
                                "values: {0}".format(response))

        return result
