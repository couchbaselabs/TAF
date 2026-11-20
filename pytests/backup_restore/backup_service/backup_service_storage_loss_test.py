"""
Backup Service functional tests where the backup node loses something it
needs while tasks run, and then gets it back:
  - the network path to the data service on the data nodes
  - the network path to the NFS server that holds the archive

The loss is made on the backup node with a firewall chain of its own,
which is taken out again after outage_secs seconds and, whatever happened
in the test, in tearDown. SSH and the REST ports stay open, so the test
can keep talking to the node.

The checks are the ones of the other cluster ops tests: after the outage
no task is left listed as running, a new backup ends done, and a restore
gives the source bucket's item count.
"""

import time

from backup_restore.backup_service.backup_service_cluster_ops_test import \
    BackupServiceClusterOpsTest
from cb_constants import CbServer


class BackupServiceStorageLossTest(BackupServiceClusterOpsTest):
    REPO_ID = "repo_storage_loss"
    FIREWALL_CHAIN = "TAF_BACKUP_SERVICE"
    NFS_PORTS = "111,2049"

    def setUp(self):
        super(BackupServiceStorageLossTest, self).setUp()
        self.outage_secs = self.input.param("outage_secs", 60)
        self.outage_count = self.input.param("outage_count", 2)
        self.outage_gap_secs = self.input.param("outage_gap_secs", 60)

    def tearDown(self):
        try:
            for node in self.cluster.servers:
                self._unblock(node)
        except Exception as e:
            self.log.error(f"Removing the firewall chain failed: {e}")
        super(BackupServiceStorageLossTest, self).tearDown()

    def _block_outgoing(self, node, ports):
        """Drop what `node` sends to the given TCP ports."""
        self.log.info(f"Dropping traffic from {node.ip} to TCP ports "
                      f"{ports}")
        chain = self.FIREWALL_CHAIN
        self._run_on_backup_node(
            f"iptables -N {chain} 2>/dev/null; iptables -F {chain}; "
            f"iptables -A {chain} -p tcp -m multiport --dports {ports} "
            f"-j DROP; "
            f"iptables -C OUTPUT -j {chain} 2>/dev/null "
            f"|| iptables -I OUTPUT -j {chain}", node=node)
        output, _ = self._run_on_backup_node(
            f"iptables -S {chain} | grep -c DROP", node=node)
        if "1" not in " ".join(str(line) for line in (output or [])):
            self.fail(f"The firewall rule was not installed on {node.ip}: "
                      f"{output}")

    def _unblock(self, node):
        chain = self.FIREWALL_CHAIN
        self._run_on_backup_node(
            f"iptables -D OUTPUT -j {chain} 2>/dev/null; "
            f"iptables -F {chain} 2>/dev/null; "
            f"iptables -X {chain} 2>/dev/null; true", node=node)

    def _outages(self, ports):
        """The disruption: outage_count outages of outage_secs seconds on
        the backup node, each starting while a task is running."""
        node = self.backup_util.server

        def disruption():
            for _ in range(self.outage_count):
                self._wait_for_running_task()
                self._block_outgoing(node, ports)
                try:
                    time.sleep(self.outage_secs)
                finally:
                    self._unblock(node)
                self.log.info(f"Traffic from {node.ip} to ports {ports} "
                              f"is allowed again")
                time.sleep(self.outage_gap_secs)

        return disruption

    def test_backups_when_data_network_is_lost(self):
        """
        The backup node cannot reach the data service on any node for
        outage_secs seconds, outage_count times, while a doc load runs and
        one-off backups keep being taken.

        params:
            outage_secs: length of one outage (default 60)
            outage_count: number of outages (default 2)
            outage_gap_secs: pause after each outage (default 60)
        """
        ports = f"{CbServer.memcached_port},{CbServer.ssl_memcached_port}"
        self._run_disruption_test(self._outages(ports))

    def test_backups_when_archive_storage_is_lost(self):
        """
        The backup node cannot reach the NFS server that holds the archive
        for outage_secs seconds, outage_count times, while a doc load runs
        and one-off backups keep being taken.

        Needs cbbackup_test=NFS.

        params: as test_backups_when_data_network_is_lost
        """
        if self.cbbackup_test != "NFS":
            self.fail("This test cuts the backup node off from its NFS "
                      "server and needs cbbackup_test=NFS")
        self._run_disruption_test(self._outages(self.NFS_PORTS))
