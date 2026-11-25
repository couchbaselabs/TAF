from cb_tools.cb_tools_base import CbCmdBase
from cb_constants import CbServer
import logging


class CbBackupMgr(CbCmdBase):
    def __init__(self, shell_conn, username="Administrator",
                 password="password", no_ssl_verify=None, log=None,
                 cloud_provider=None, kms_provider=None,
                 obj_staging_dir=None):
        CbCmdBase.__init__(self, shell_conn, "cbbackupmgr",
                           username=username, password=password)
        if no_ssl_verify is None:
            no_ssl_verify = CbServer.use_https
        self.cli_flags = ""
        if no_ssl_verify:
            self.cli_flags += " --no-ssl-verify"
        if log:
            self.log = log
        else:
            self.log = logging.getLogger("test")
        self.cloud_provider = cloud_provider
        self.kms_provider = kms_provider
        self.obj_staging_dir = obj_staging_dir

    def _append_km_flags(self, cmd):
        if self.kms_provider is not None:
            cmd += " %s" % self.kms_provider.get_km_flags(self.shellConn)
        return cmd

    def _credential_flags(self):
        """
        ' -u <user> -p <password>', or '' when this instance was built with
        username=None.

        The empty form is for certificate-only authentication: the client
        certificate passed via --client-cert/--client-key is then the only
        thing identifying the caller, which is what tests of the internal
        identity password check under mTLS need to exercise.
        """
        if self.username is None:
            return ""
        return " -u %s -p %s" % (self.username, self.password)

    @staticmethod
    def _append_client_cert_flags(cmd, client_cert=None, client_key=None):
        """
        Append --client-cert/--client-key for an mTLS-authenticated cluster
        connection (e.g. CRL revocation testing against a mandatory-mTLS
        cluster). Deliberately independent of `cli_flags`'s
        --no-ssl-verify -- that flag only controls server-certificate
        verification and doesn't conflict with the client presenting its
        own certificate.
        """
        if client_cert:
            cmd += " --client-cert %s" % client_cert
        if client_key:
            cmd += " --client-key %s" % client_key
        return cmd

    def _append_obj_store_flags(self, cmd, obj_staging_dir=None):
        """
        Append the object-store flags, if this instance backs an object store.

        The staging dir is a property of the node/object-store pairing rather
        than of an individual command, so it is normally set once via
        __init__; `obj_staging_dir` overrides it for a single call.
        """
        staging_dir = obj_staging_dir or self.obj_staging_dir
        if staging_dir:
            cmd += " --obj-staging-dir %s" % staging_dir
        if self.cloud_provider is None:
            return cmd
        cmd += " %s" % self.cloud_provider.get_cbbackupmgr_flags(self.shellConn)
        return cmd

    """
    Method to backup a Couchbase cluster using cbbackupmgr backup command

    :param archive_dir str: The location of the backup archive directory.
                            When backing up directly to S3, prefix with s3://${BUCKET_NAME}/
    :param repo_name str: The name of the backup repository to backup data into
    :param cluster_host str: The hostname of one of the nodes in the cluster to back up
    :param resume bool: If True, resume a previous backup that did not complete successfully
    :param purge bool: If True, remove partial backup and restart from previous successful backup
    :param threads int: Number of concurrent clients to use when taking a backup
    :param no_progress_bar bool: If True, suppress progress bar output
    :param full_backup bool: If True, perform a full backup instead of incremental
    :param value_compression str: Compression policy for backed up values.
                                  Options: "unchanged", "uncompressed", "compressed" (default: "compressed")
    :param skip_last_compaction bool: If True, skip the last compaction checkpoint
    :param consistency_check int: Consistency check window in seconds (Enterprise Edition feature)
    """

    def backup(self, archive_dir, repo_name, cluster_host=None,
               resume=False, purge=False, threads=None,
               no_progress_bar=False, full_backup=False,
               value_compression=None, skip_last_compaction=False,
               consistency_check=None, obj_staging_dir=None,
               client_cert=None, client_key=None):
        """
        Execute cbbackupmgr backup command

        :param client_cert str: Path to a client certificate for mTLS auth
                                against the cluster
        :param client_key str: Path to the client certificate's private key
        """
        if cluster_host is None:
            if CbServer.use_https:
                cluster_host = f"https://{self.shellConn.server.ip}:{self.port}"
            else:
                cluster_host = f"http://{self.shellConn.server.ip}:{self.port}"

        cmd = "%s backup --archive %s --repo %s --cluster %s%s" % (
            self.cbstatCmd, archive_dir, repo_name, cluster_host,
            self._credential_flags())

        if resume:
            cmd += " --resume"

        if purge:
            cmd += " --purge"

        if threads:
            cmd += " --threads %d" % threads

        if no_progress_bar:
            cmd += " --no-progress-bar"

        if full_backup:
            cmd += " --full-backup"

        if value_compression:
            cmd += " --value-compression %s" % value_compression

        if skip_last_compaction:
            cmd += " --skip-last-compaction"

        if consistency_check:
            cmd += " --consistency-check %d" % consistency_check

        cmd += self.cli_flags
        cmd = self._append_client_cert_flags(cmd, client_cert, client_key)

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error

    """
    Method to create a backup repository using cbbackupmgr config command

    :param archive_dir str: The location of the backup archive directory
    :param repo_name str: The name of the backup repository to create
    """

    def create_repo(self, archive_dir, repo_name, exclude=None, include=None,
                    worm_period=None, default_retention=None,
                    obj_staging_dir=None, encrypted=False,
                    disable_external_catalogs=False,
                    disable_cluster_query=False):
        """
        Execute cbbackupmgr config command to create a repository

        disable_external_catalogs and disable_cluster_query together make a
        repo that a bucket-scoped data_backup user can back up: without
        them cbbackupmgr asks for cluster-level endpoints that role cannot
        read.
        """
        cmd = "%s config --archive %s --repo %s" % (
            self.cbstatCmd, archive_dir, repo_name)

        if exclude:
            cmd += " --exclude-data " + ",".join(exclude)
        if include:
            cmd += " --include-data " + ",".join(include)

        if worm_period is not None:
            cmd += " --worm %s" % worm_period

        if default_retention is not None:
            cmd += " --default-retention %s" % default_retention

        if encrypted:
            cmd += " --encrypted"

        if disable_external_catalogs:
            cmd += " --disable-external-catalogs"
        if disable_cluster_query:
            cmd += " --disable-cluster-query"

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error
    def worm(self, archive_dir, repo_name, period, obj_staging_dir=None):
        """
        Execute cbbackupmgr worm command to enable or disable WORM.
        """
        cmd = "%s worm --archive %s --repo %s --period %s" % (
            self.cbstatCmd, archive_dir, repo_name, period)

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error

    def info(self, archive_dir, repo_name=None, obj_staging_dir=None,
             json_output=False):
        """
        Execute cbbackupmgr info command. json_output adds --json.
        """
        cmd = "%s info --archive %s" % (self.cbstatCmd, archive_dir)

        if repo_name:
            cmd += " --repo %s" % repo_name

        if json_output:
            cmd += " --json"

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error

    """
    Method to restore a backup to a Couchbase cluster using cbbackupmgr restore command

    :param archive_dir str: The location of the backup archive directory
    :param repo_name str: The name of the backup repository to restore from
    :param cluster_host str: The hostname of one of the nodes in the cluster to restore to
    :param backup_id str: Optional backup ID to restore (if not specified, restores latest)
    :param no_progress_bar bool: If True, suppress progress bar output
    :param threads int: Number of concurrent clients to use when restoring
    :param auto_create_buckets bool: If True, automatically create buckets during restore
    :param map_data str: Optional mapping for data (e.g., "source_bucket=target_bucket")
    :param map_indexes bool: If True, map indexes during restore
    :param map_views bool: If True, map views during restore
    :param map_gsi_indexes bool: If True, map GSI indexes during restore
    :param map_ft_indexes bool: If True, map full-text indexes during restore
    :param map_analytics bool: If True, map analytics during restore
    :param map_eventing bool: If True, map eventing during restore
    :param filter_keys str: Optional filter for keys to restore
    :param filter_values str: Optional filter for values to restore
    """

    def restore(self, archive_dir, repo_name, cluster_host=None,
                backup_id=None, no_progress_bar=False, threads=None,
                auto_create_buckets=False, map_data=None,
                map_indexes=True, map_views=True,
                map_gsi_indexes=True, map_ft_indexes=True,
                map_analytics=True, map_eventing=True,
                filter_keys=None, filter_values=None,
                allow_non_worm=False, force_updates=False,
                include_data=None, obj_staging_dir=None,
                client_cert=None, client_key=None, start=None, end=None,
                resume=False, purge=False, enable_bucket_config=False):
        """
        Execute cbbackupmgr restore command
        :param resume bool: Continue the last restore from where it failed
                            (--resume)
        :param purge bool: Drop the last failed restore's progress and
                           restart it from zero (--purge)
        :param enable_bucket_config bool: If True, pass --enable-bucket-config
                                          so the bucket settings saved in the
                                          backup are applied to the target
        :param start str: First backup to restore (--start): name, 1-based
                          index or date. Default: oldest.
        :param end str: Last backup to restore, inclusive (--end).
                        Default: newest.
        :param force_updates bool: If True, pass --force-updates so restored
                                   documents get fresh CAS values instead of
                                   reusing ones that may already exist in the
                                   bucket's history (e.g. restoring into a
                                   bucket that was previously flushed while
                                   continuous backup was enabled)
        :param client_cert str: Path to a client certificate for mTLS auth
                                against the cluster
        :param client_key str: Path to the client certificate's private key
        """
        if cluster_host is None:
            if CbServer.use_https:
                cluster_host = f"https://{self.shellConn.server.ip}:{self.port}"
            else:
                cluster_host = f"http://{self.shellConn.server.ip}:{self.port}"

        cmd = "%s restore --archive %s --repo %s --cluster %s%s" % (
            self.cbstatCmd, archive_dir, repo_name, cluster_host,
            self._credential_flags())

        if backup_id:
            cmd += " --backup %s" % backup_id

        if start:
            cmd += f" --start {start}"
        if end:
            cmd += f" --end {end}"

        if no_progress_bar:
            cmd += " --no-progress-bar"

        if threads:
            cmd += " --threads %d" % threads

        if auto_create_buckets:
            cmd += " --auto-create-buckets"

        if enable_bucket_config:
            cmd += " --enable-bucket-config"

        if map_data:
            cmd += " --map-data %s" % map_data

        if not map_indexes:
            cmd += " --disable-indexes"
        if not map_views:
            cmd += " --disable-views"
        if not map_gsi_indexes:
            cmd += " --disable-gsi-indexes"
        if not map_ft_indexes:
            cmd += " --disable-ft-indexes"
        if not map_analytics:
            cmd += " --disable-analytics"
        if not map_eventing:
            cmd += " --disable-eventing"

        if filter_keys:
            cmd += " --filter-keys %s" % filter_keys
        if filter_values:
            cmd += " --filter-values %s" % filter_values
        if include_data:
            cmd += " --include-data %s" % include_data

        if allow_non_worm:
            cmd += " --allow-non-worm"

        if force_updates:
            cmd += " --force-updates"

        if resume:
            cmd += " --resume"
        if purge:
            cmd += " --purge"

        cmd += self.cli_flags
        cmd = self._append_client_cert_flags(cmd, client_cert, client_key)

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error

    """
    Method to remove a backup repository using cbbackupmgr remove command

    :param archive_dir str: The location of the backup archive directory
    :param repo_name str: The name of the backup repository to remove
    :param backup_range str: Optional backup range to remove (e.g., "1-5" or "1,3,5")
    """

    def remove(self, archive_dir, repo_name, backup_range=None,
               obj_versions=False, obj_staging_dir=None):
        """
        Execute cbbackupmgr remove command to remove a repository or specific backups
        """
        cmd = "%s remove --archive %s --repo %s" % (
            self.cbstatCmd, archive_dir, repo_name)

        if backup_range:
            cmd += " --backups %s" % backup_range

        if obj_versions:
            cmd += " --obj-versions"

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error

    def generate_docs(self, num_docs, bucket_name, size, cluster_host=None):
        """
        Execute cbbackupmgr generate command to create documents in a bucket

        No object-store or KMS flags: generate rejects them.

        :param num_docs int: Number of documents to generate
        :param bucket_name str: Name of the bucket to generate documents in
        :param size int: Size of each document in bytes
        :param cluster_host str: The hostname of one of the nodes in the cluster
        """
        if cluster_host is None:
            if CbServer.use_https:
                cluster_host = f"https://{self.shellConn.server.ip}:{self.port}"
            else:
                cluster_host = f"http://{self.shellConn.server.ip}:{self.port}"

        cmd = "%s generate -b %s -n %d -c %s%s -s %d" % (
            self.cbstatCmd, bucket_name, num_docs, cluster_host,
            self._credential_flags(), size)

        cmd += self.cli_flags

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error

    def merge(self, archive_dir, repo_name, start, end, obj_staging_dir=None):
        """
        Execute cbbackupmgr merge command to merge a range of backups.

        :param archive_dir str: The location of the backup archive directory.
        :param repo_name str: The name of the backup repository.
        :param start: The start of the merge range (either an integer backup number or a timestamp string).
        :param end: The end of the merge range (either an integer backup number or a timestamp string).
        """

        if start is None and end is None:
            extra_flags = ""
        else:
            extra_flags = "--start %s --end %s" % (start, end)

        cmd = "%s merge --archive %s --repo %s %s" % (
            self.cbstatCmd, archive_dir, repo_name, extra_flags)

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)
        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error

    def examine(self, archive_dir, repo_name, key, collection_string=None,
                obj_staging_dir=None):
        """Execute cbbackupmgr examine to inspect a document by key.

        :param archive_dir str: Backup archive directory.
        :param repo_name str: Backup repository name.
        :param key str: Document key to examine.
        :param collection_string str: Optional collection path
               (scope.collection.key format).
        """
        cmd = "%s examine --archive %s --repo %s -k %s" % (
            self.cbstatCmd, archive_dir, repo_name, key)
        if collection_string:
            cmd += " --collection-string %s" % collection_string
        cmd += self.cli_flags

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        cmd = self._append_km_flags(cmd)

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)
        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error

    def collect_logs(self, archive_dir=None, output_dir=None,
                      obj_staging_dir=None):
        """
        Execute cbbackupmgr collect-logs command to collect logs.

        :param archive_dir str: The location of the backup archive directory.
        :param output_dir str: The directory to output the collected logs to.
        """
        cmd = "%s collect-logs" % self.cbstatCmd

        if archive_dir:
            cmd += " --archive %s" % archive_dir

        cmd = self._append_obj_store_flags(cmd, obj_staging_dir)

        if output_dir:
            cmd += " --output-dir %s" % output_dir

        self.log.info(f"Executing command: {cmd}")
        output, error = self._execute_cmd(cmd)

        self.log.info(f"Command output: {output}")

        if not output or error:
            self.log.error(f"Command failed with error: {error}")

        return output, error
