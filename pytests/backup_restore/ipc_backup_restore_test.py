import time
import uuid

import requests

from couchbase_utils.security_utils.ipc_utils import IPCUtils
from pytests.backup_restore.ipc_backup_restore_base import IPCBackupRestoreBase


class IPCBackupRestoreTest(IPCBackupRestoreBase):
    """
    Internal identity password check under mTLS -- Backup Service and
    cbbackupmgr.

    Covered:
      * Backup Service REST -- a certificate-only internal connection
        cannot reach Backup endpoints, the internal identity needs its
        password, and the refusal is audited.
      * Exploit across interfaces -- the forged-SAN certificate is refused
        on the Backup Service port, and credentials sent with it decide the
        privileges.
      * cbbackupmgr -- backup and restore with an internal certificate.
      * Backup Service tasks -- full and incremental backup and restore
        with the setting on, on the path where the service presents its
        internal certificate.
      * Internal password rotation and runtime toggle -- Backup Service
        tasks survive both while they run.
    """

    # -- Backup Service REST: certificate alone -------------------------------

    def test_backup_service_rejects_internal_cert_alone(self):
        """
        A certificate carrying the internal SAN, presented with no
        credentials, must not authenticate to the Backup Service once the
        setting is on, under every clientCertAuth state that reads client
        certificates.

        For each state in cca_states:
          1. Setting off: the forged certificate alone reads
             /api/v1/cluster/self (200). This is the "before" evidence; if it
             stops reproducing, the "after" half proves nothing.
          2. Setting on: the forged and the genuine internal certificate
             alone get 401 on reads and on POST /plan, the POST creates
             nothing, and the refusal names no internal identity.
          3. Setting on: the same certificate with admin credentials still
             works, so the 401 is the certificate losing identity rather
             than the connection being broken.
          4. Setting on: the genuine internal certificate with '@internal'
             and the node's current internal password is accepted (200);
             with a wrong password it is refused (401).
          5. An internal-SAN certificate from a CA the cluster does not
             trust authenticates nobody, with the setting off or on.
          6. The same holds through the cluster manager's proxy to the
             Backup Service (/_p/backup on the management TLS port): the
             certificate alone is answered with the setting off and gets
             401 with it on.
        Checked on the Backup Service node; the conf runs exactly one.
        """
        states = self.input.param("cca_states", "enable:hybrid:mandatory")
        node = self.backup_node
        forged = self.generate_forged_internal_cert()
        genuine = self.generate_internal_client_cert(self.ca_cert,
                                                     self.ca_key)
        other_ca, other_key = self.crl_utils.generate_ca("IPCUntrustedCA")
        untrusted = self.generate_forged_internal_cert(other_ca, other_key)

        for cca in states.split(":"):
            self.set_client_cert_auth(cca)

            self.log.info(f"[{cca}] Step 1: setting off -- bypass baseline")
            self.set_ipc_setting(False)
            self.assert_backup_service_status(
                200, f"[{cca}] With {self.IPC_SETTING} off, the forged "
                     f"certificate should read the Backup Service on "
                     f"{node.ip} as @internal. If this baseline no longer "
                     f"reproduces, the setting-on checks prove nothing",
                cert=forged)
            self.assert_untrusted_cert_refused(
                untrusted, f"[{cca}] setting off, untrusted CA")
            self.assert_status(
                self.mtls_request(*forged, path=self.BACKUP_PROXY_PATH,
                                  server=node),
                200, f"[{cca}] setting off, forged cert alone through the "
                     f"proxy on {node.ip}")

            self.log.info(f"[{cca}] Step 2: setting on -- refused")
            self.set_ipc_setting(True)
            self.assert_backup_service_refuses_cert_alone(
                forged, what=f"[{cca}] forged cert alone")
            self.assert_backup_service_refuses_cert_alone(
                genuine, what=f"[{cca}] genuine cert alone")

            self.log.info(f"[{cca}] Step 3: setting on -- cert + admin")
            self.assert_backup_service_status(
                200, f"[{cca}] Certificate plus admin credentials on "
                     f"{node.ip}",
                cert=forged, auth=self.admin_auth)

            self.log.info(f"[{cca}] Step 4: setting on -- cert + internal "
                          f"password")
            password = self.internal_passwords(node)[0]
            resp = self.backup_service_tls(
                "GET", "/cluster/self", cert=genuine,
                auth=(self.INTERNAL_USER, password))
            self.assertEqual(
                resp.status_code, 200,
                f"[{cca}] The genuine internal certificate with "
                f"{self.INTERNAL_USER} and the node's current internal "
                f"password must be accepted; got {resp.status_code}: "
                f"{resp.text[:300]}")
            resp = self.backup_service_tls(
                "GET", "/cluster/self", cert=genuine,
                auth=(self.INTERNAL_USER, "not-the-internal-password"))
            self.assertEqual(
                resp.status_code, 401,
                f"[{cca}] {self.INTERNAL_USER} with a wrong password must "
                f"be 401; got {resp.status_code}: {resp.text[:300]}")
            self.assert_no_internal_identity_leak(resp, "wrong password")

            self.log.info(f"[{cca}] Step 5: setting on -- untrusted CA")
            self.assert_untrusted_cert_refused(
                untrusted, f"[{cca}] setting on, untrusted CA")

            self.log.info(f"[{cca}] Step 6: setting on -- proxy")
            for cert, what in ((forged, "forged"), (genuine, "genuine")):
                self.assert_status(
                    self.mtls_request(*cert, path=self.BACKUP_PROXY_PATH,
                                      server=node),
                    401, f"[{cca}] setting on, {what} cert alone through "
                         f"the proxy on {node.ip}")

        self.log.info("Backup Service refuses the internal certificate alone "
                      "in every clientCertAuth state once the setting is on")

    def assert_untrusted_cert_refused(self, cert, what):
        """An internal-SAN certificate from an untrusted CA must not get an
        authenticated answer: either the TLS handshake fails or the request
        is answered 401."""
        try:
            resp = self.backup_service_tls("GET", "/cluster/self", cert=cert)
        except requests.exceptions.RequestException as exc:
            self.log.info(f"{what}: refused below HTTP ({exc})")
            return
        self.assertEqual(
            resp.status_code, 401,
            f"{what}: a certificate from a CA the cluster does not trust "
            f"got {resp.status_code}: {resp.text[:300]}")
        self.assert_no_internal_identity_leak(resp, what)

    def test_backup_service_refusal_is_audited(self):
        """
        A certificate-only request refused by the Backup Service is
        audited.

          1. Audit on, setting on.
          2. The forged certificate alone gets 401 through the cluster
             manager's proxy to the Backup Service, and a new
             authentication-failure event is written. This also shows the
             audit log is being written and read correctly.
          3. The forged certificate alone gets 401 from the Backup Service
             port itself, and the service writes its own 'Access denied'
             event (or an authentication-failure event).
        No such event may name the internal identity as the user.
        """
        self.set_client_cert_auth("enable")
        forged = self.generate_forged_internal_cert()
        audit_was_on = self.rest.getAuditSettings().get("auditdEnabled")
        self.assertIs(self.rest.setAuditSettings(enabled="true"), True,
                      "Failed to enable audit")
        try:
            self._check_refusals_are_audited(forged)
        finally:
            self.rest.setAuditSettings(
                enabled="true" if audit_was_on else "false")

    def _check_refusals_are_audited(self, forged):
        self.set_ipc_setting(True)
        self.assert_backup_service_status(
            401, "forged cert alone before the audited requests",
            cert=forged)
        nodes = self.cluster.servers[:self.nodes_init]

        def line_counts():
            return {n.ip: self.audit_line_count(n) for n in nodes}

        def check(events):
            for event in events:
                self.log.info(f"Refusal audit event: {event}")
                self.assertNotEqual(
                    event.get("real_userid", {}).get("user"), "internal",
                    f"The refusal was audited as the internal identity: "
                    f"{event}")

        self.log.info("Step 2: refusal through the proxy")
        baselines = line_counts()
        self.assert_status(
            self.mtls_request(*forged, path=self.BACKUP_PROXY_PATH,
                              server=self.backup_node),
            401, "forged cert alone through the proxy")
        check(self.wait_for_refusal_audit(
            baselines, "the proxy to the Backup Service refusing a "
                       "certificate alone"))

        self.log.info("Step 3: refusal on the Backup Service port")
        baselines = line_counts()
        resp = self.backup_service_tls("GET", "/cluster/self", cert=forged)
        self.assertEqual(resp.status_code, 401,
                         f"forged cert alone: {resp.status_code}")
        check(self.wait_for_refusal_audit(
            baselines, "the Backup Service port refusing a certificate "
                       "alone",
            event_ids=(self.BACKUP_ACCESS_DENIED_AUDIT_ID,
                       self.AUTH_FAILURE_AUDIT_ID)))

    # -- Backup Service REST: credentials decide ------------------------------

    def test_backup_service_credentials_decide_over_internal_cert(self):
        """
        With the setting on, the credentials sent alongside an internal
        certificate decide who the caller is and what they may do on the
        Backup Service. The certificate adds nothing.

        For each state in cca_states:
          1. Setting off: forged cert + ro_admin credentials can create a
             plan. The certificate overrides the credentials and the caller
             runs as @internal. This is the privilege escalation the setting
             removes.
          2. Setting on: the same request gets 403 and creates nothing.
          3. Setting on: forged cert + backup_admin creates a plan (200), so
             the 403 above comes from RBAC, not from the certificate.
          4. Setting on: forged cert + wrong password, and forged cert + a
             user that does not exist, both get 401.
        """
        states = self.input.param("cca_states", "enable:hybrid:mandatory")
        # Users first: the framework's RBAC calls go over HTTPS with no
        # client certificate, which 'mandatory' refuses.
        ro_user, ro_pw = self._create_rbac_test_user(
            "ipc_bkp_ro", "ro_admin", password=self.TEST_PASSWORD)
        ba_user, ba_pw = self._create_rbac_test_user(
            "ipc_bkp_admin", "backup_admin", password=self.TEST_PASSWORD)
        forged = self.generate_forged_internal_cert()

        def post_plan(auth, label):
            name = f"ipc_{label}_{uuid.uuid4().hex[:6]}"
            resp = self.backup_service_tls(
                "POST", f"/plan/{name}", cert=forged, auth=auth,
                body=self.plan_body(name))
            created = self.plan_exists(name)
            if created:
                self._service_plans.append(name)
            return resp, created

        for cca in states.split(":"):
            self.set_client_cert_auth(cca)

            self.log.info(f"[{cca}] Step 1: setting off -- cert + ro_admin "
                          f"escalates")
            self.set_ipc_setting(False)
            self.assert_backup_service_status(
                200, f"[{cca}] forged cert alone with the setting off",
                cert=forged)
            resp, created = post_plan((ro_user, ro_pw), "ro_off")
            self.assertTrue(
                resp.status_code == 200 and created,
                f"[{cca}] With {self.IPC_SETTING} off the certificate "
                f"should override ro_admin's credentials and create the "
                f"plan as @internal; got {resp.status_code}: "
                f"{resp.text[:300]} (created={created}). The escalation "
                f"baseline no longer reproduces.")

            self.log.info(f"[{cca}] Step 2: setting on -- cert + ro_admin "
                          f"is just ro_admin")
            self.set_ipc_setting(True)
            self.assert_backup_service_status(
                401, f"[{cca}] forged cert alone with the setting on",
                cert=forged)
            resp, created = post_plan((ro_user, ro_pw), "ro_on")
            self.assertEqual(
                resp.status_code, 403,
                f"[{cca}] With {self.IPC_SETTING} on, ro_admin's "
                f"credentials decide, and ro_admin may not create a backup "
                f"plan; expected 403, got {resp.status_code}: "
                f"{resp.text[:300]}")
            self.assertFalse(created,
                             f"[{cca}] A 403'd POST /plan created the plan")

            self.log.info(f"[{cca}] Step 3: setting on -- cert + "
                          f"backup_admin")
            resp, created = post_plan((ba_user, ba_pw), "ba_on")
            self.assertTrue(
                resp.status_code == 200 and created,
                f"[{cca}] backup_admin's own credentials should create a "
                f"plan; got {resp.status_code}: {resp.text[:300]} "
                f"(created={created})")

            self.log.info(f"[{cca}] Step 4: setting on -- cert + bad "
                          f"credentials")
            for auth, what in (
                    ((ba_user, "wrong-password"), "wrong password"),
                    (("ipc_no_such_user", self.TEST_PASSWORD),
                     "non-existent user")):
                resp = self.backup_service_tls("GET", "/cluster/self",
                                               cert=forged, auth=auth)
                self.assertEqual(
                    resp.status_code, 401,
                    f"[{cca}] Certificate + {what} must be 401 with the "
                    f"setting on -- the certificate must not stand in for "
                    f"failed credentials; got {resp.status_code}: "
                    f"{resp.text[:300]}")
                self.assert_no_internal_identity_leak(resp, what)

        self.log.info("Backup Service grants exactly the credentials' "
                      "privileges when the setting is on")

    # -- cbbackupmgr ----------------------------------------------------------

    def test_cbbackupmgr_internal_cert_needs_credentials(self):
        """
        cbbackupmgr presenting an internal certificate, with the setting on
        and clientCertAuth=cca_state ('mandatory' or 'hybrid').

          1. Cert alone: backup fails at client bootstrap and adds no backup
             to the repo.
          2. Cert + ro_admin: refused, at the backup-permission check or
             by the data service, and adds no complete backup.
          3. Cert + data_backup (repo created with the flags a bucket-scoped
             role needs): backup succeeds. The least-privileged backup role
             works on its own credentials. The same certificate completing
             here also shows step 1 failed on authentication, not on TLS.
          4. Escalation check on a repo WITHOUT those flags, which needs the
             cluster-level /api/v1/backup that data_backup cannot read:
             cert + data_backup succeeds with the setting off (the
             certificate overrides the credentials) and fails with it on.
          5. Restore with the cert alone fails at bootstrap and leaves the
             target bucket empty.
          6. Restore with cert + admin restores every item.
        """
        cca = self.input.param("cca_state", "mandatory")
        # Users first: the framework's RBAC calls go over HTTPS with no
        # client certificate, which 'mandatory' refuses.
        ro_user, ro_pw = self._create_rbac_test_user(
            "ipc_cbm_ro", "ro_admin", password=self.TEST_PASSWORD)
        db_user, db_pw = self._create_rbac_test_user(
            "ipc_cbm_db", f"data_backup[{self.source_bucket}]",
            password=self.TEST_PASSWORD)
        self.set_client_cert_auth(cca)
        self.set_ipc_setting(True)

        forged = self.generate_forged_internal_cert()
        cert, key = self.copy_cert_to_backup_node(*forged)
        cert_args = {"cluster_host": self.cluster_host_tls,
                     "client_cert": cert, "client_key": key,
                     "no_progress_bar": True}
        source_items = self.bucket_item_count(self.source_bucket)
        archive, repo = self.configure_cbm_repo("main",
                                                data_backup_compatible=True)

        self.log.info("Step 1: cert alone -- refused at bootstrap")
        out, err = self.new_backup_mgr(cert_only=True).backup(
            archive, repo, purge=True, **cert_args)
        self.assert_cbm_failed_with(out, err, self.CBM_BOOTSTRAP_AUTH_ERROR,
                                    "cbbackupmgr backup, cert alone")
        self.assertEqual(self.cbm_backup_count(archive, repo), 0,
                         "A refused cert-only backup left a backup behind")

        self.log.info("Step 2: cert + ro_admin -- no backup permission")
        out, err = self.new_backup_mgr(username=ro_user, password=ro_pw).backup(
            archive, repo, purge=True, **cert_args)
        self.assert_cbm_failed_with(
            out, err, self.CBM_PERMISSION_ERROR + (self.CBM_KV_AUTH_ERROR,),
            "cbbackupmgr backup, cert + ro_admin")
        self.assertEqual(self.cbm_backup_count(archive, repo), 0,
                         "A refused ro_admin backup left a complete backup")

        self.log.info("Step 3: cert + data_backup -- succeeds on its own "
                      "credentials")
        out, err = self.new_backup_mgr(username=db_user, password=db_pw).backup(
            archive, repo, purge=True, **cert_args)
        self.assert_cbm_succeeded(out, err, "Backup completed successfully",
                                  "cbbackupmgr backup, cert + data_backup")
        self.assertEqual(self.cbm_backup_count(archive, repo), 1,
                         "cert + data_backup backup not recorded")

        self.log.info("Step 4: escalation check on a repo that needs "
                      "/api/v1/backup")
        strict_archive, strict_repo = self.configure_cbm_repo("strict")
        db_mgr = self.new_backup_mgr(username=db_user, password=db_pw)
        self.set_ipc_setting(False)
        out, err = db_mgr.backup(strict_archive, strict_repo, purge=True,
                                 **cert_args)
        self.assert_cbm_succeeded(
            out, err, "Backup completed successfully",
            "Setting off, cert + data_backup on a repo needing "
            "/api/v1/backup (the certificate should override the "
            "credentials -- baseline for the escalation)")
        self.set_ipc_setting(True)
        out, err = db_mgr.backup(strict_archive, strict_repo, purge=True,
                                 **cert_args)
        self.assert_cbm_failed_with(
            out, err, self.CBM_PERMISSION_ERROR,
            "Setting on, cert + data_backup on a repo needing "
            "/api/v1/backup -- the certificate must not lend data_backup "
            "cluster-level backup rights")

        self.log.info("Step 5: restore with the cert alone")
        target = self.create_restore_bucket("cbm_rst")
        map_data = f"{self.source_bucket}={target}"
        out, err = self.new_backup_mgr(cert_only=True).restore(
            archive, repo, map_data=map_data, **cert_args)
        self.assert_cbm_failed_with(out, err, self.CBM_BOOTSTRAP_AUTH_ERROR,
                                    "cbbackupmgr restore, cert alone")
        self.assertEqual(self.bucket_item_count(target), 0,
                         "A refused cert-only restore wrote to the target")

        self.log.info("Step 6: restore with cert + admin")
        out, err = self.new_backup_mgr().restore(
            archive, repo, map_data=map_data, **cert_args)
        self.assert_cbm_succeeded(out, err, "Restore completed successfully",
                                  "cbbackupmgr restore, cert + admin")
        restored = self.wait_for_item_count(target, source_items)
        self.assertEqual(restored, source_items,
                         f"Restored {restored} of {source_items} items")

        self.log.info(f"cbbackupmgr under clientCertAuth={cca}: the "
                      f"internal certificate needs credentials, and they "
                      f"alone set the privileges")

    # -- Backup Service tasks (internal auth) ---------------------------------

    def _prepare_task_cluster(self, cca):
        """
        Put the cluster where the setting can affect a Backup Service task:
        node-to-node encryption on and clientCertAuth 'hybrid' or
        'mandatory'. Only then does the cbbackupmgr the service spawns
        present the node's internal certificate. Encryption first: changing
        it goes through the framework's REST, which 'mandatory' refuses.
        """
        self.assertIn(
            cca, ("hybrid", "mandatory"),
            "With clientCertAuth 'enable' or 'disable' the Backup Service "
            "presents no client certificate, so the setting cannot affect "
            "its tasks")
        self.ensure_n2n_level(self.input.param("n2n_level", "all"))
        self.set_client_cert_auth(cca)

    def test_backup_service_tasks_with_ipc_enabled(self):
        """
        The Backup Service's own work keeps running with the setting on, on
        the path the setting governs: node-to-node encryption on and
        clientCertAuth=cca_state, where the cbbackupmgr it spawns presents
        the node's internal certificate.

          1. Setting off: full backup -> done. The access logs show
             cbbackupmgr's REST calls as @internal: the certificate was
             presented and, with the setting off, decided the identity.
             Without this the steps below would prove nothing.
          2. Setting on: more docs, incremental backup -> done, two
             backups. The access logs show cbbackupmgr as @backup and never
             as @internal: the service authenticated with its own password.
          3. Restore to the plain management port with admin credentials
             -> done, item count matches. No certificate is involved, so
             this is a functional check only.
          4. With restore_over_tls=True: restore to the TLS management
             port with admin credentials -> done, item count matches. Only
             for 'hybrid': the service presents no client certificate to an
             explicit restore target, which 'mandatory' requires.
        """
        cca = self.input.param("cca_state", "mandatory")
        self._prepare_task_cluster(cca)
        forged = self.generate_forged_internal_cert()
        repo = self.create_service_repo("tasks")

        self.log.info("Step 1: setting off -- full backup as @internal")
        self.set_ipc_setting(False)
        self.assert_backup_service_status(
            200, "forged cert alone with the setting off", cert=forged)
        logs = self.access_log_baselines()
        self.assert_service_task_done(
            repo, self.start_service_backup(repo, True), "Full backup")
        users = self.cbbackupmgr_rest_users(logs)
        self.log.info(f"Setting off: cbbackupmgr REST identities {users}")
        self.assertIn(
            self.INTERNAL_USER, users,
            f"With {self.IPC_SETTING} off the Backup Service's cbbackupmgr "
            f"should reach the cluster as {self.INTERNAL_USER} through its "
            f"internal certificate; the access logs show {users}. The "
            f"certificate path is not in use, so the setting-on steps "
            f"would prove nothing.")

        self.log.info("Step 2: setting on -- incremental backup as @backup")
        self.set_ipc_setting(True)
        self.assert_backup_service_status(
            401, "forged cert alone with the setting on", cert=forged)
        source_items = self._load_docs(self.source_bucket, self.load_items,
                                       prefix="incr")
        logs = self.access_log_baselines()
        self.assert_service_task_done(
            repo, self.start_service_backup(repo, False),
            "Incremental backup")
        users = self.cbbackupmgr_rest_users(logs)
        self.log.info(f"Setting on: cbbackupmgr REST identities {users}")
        self.assertIn(
            self.BACKUP_SERVICE_USER, users,
            f"With {self.IPC_SETTING} on the Backup Service's cbbackupmgr "
            f"should authenticate as {self.BACKUP_SERVICE_USER}; the "
            f"access logs show {users}")
        self.assertNotIn(
            self.INTERNAL_USER, users,
            f"With {self.IPC_SETTING} on no cbbackupmgr request may run as "
            f"{self.INTERNAL_USER}; the access logs show {users}")
        self.assertEqual(self.service_backup_count(repo), 2,
                         "Expected one full and one incremental backup")

        self.log.info("Step 3: restore to the plain port (functional)")
        target = self.create_restore_bucket("svc_rst")
        self.assert_service_task_done(
            repo, self.start_service_restore(repo, target), "Restore")
        restored = self.wait_for_item_count(target, source_items)
        self.assertEqual(restored, source_items,
                         f"Restored {restored} of {source_items} items")

        if self.input.param("restore_over_tls", False):
            self.log.info("Step 4: restore to the TLS port")
            tls_target = self.create_restore_bucket("svc_tls")
            self.assert_service_task_done(
                repo, self.start_service_restore(repo, tls_target,
                                                 over_tls=True),
                "Restore to the TLS port")
            restored = self.wait_for_item_count(tls_target, source_items)
            self.assertEqual(
                restored, source_items,
                f"TLS restore: {restored} of {source_items} items")

        self.log.info(f"Backup Service backup and restore work with "
                      f"{self.IPC_SETTING} on and clientCertAuth={cca}")

    def test_backup_service_tasks_across_internal_password_rotation(self):
        """
        Backup Service tasks keep authenticating while the internal password
        rotates under them.

        With node-to-node encryption on, clientCertAuth=mandatory and the
        setting on:
          1. Rotation interval at its 30 s minimum: backups keep succeeding
             for long enough to span at least one automatic rotation, and the
             password is confirmed to have changed.
          2. On-demand rotation on every node while a backup is running.
             The protection sleep is lowered so the old password really
             stops working during the task, and the backup is confirmed
             running before the rotation and still running after it. The
             backup completes.
          3. On the Backup Service port the old internal password is
             refused and the new one accepted.
          4. Restore after the rotations restores every item.
        """
        nodes = self.cluster.servers[:self.nodes_init]
        # Rotation settings before 'mandatory': the interval's original
        # value is read through the framework's HTTPS REST client.
        first_password = self.internal_passwords(self.backup_node)[0]
        self.set_rotation_interval(30000)
        self.set_protection_sleep(
            self.input.param("protection_sleep_ms", 2000))
        self._prepare_task_cluster("mandatory")
        self.set_ipc_setting(True)
        genuine = self.generate_internal_client_cert(self.ca_cert,
                                                     self.ca_key)
        repo = self.create_service_repo("rotation")

        self.log.info("Step 1: backups across automatic rotations")
        # Keep backing up until the password has rotated and at least one
        # backup has run after it, or give up after 3 minutes (6 intervals).
        deadline = time.time() + 180
        backups, backups_after_rotation = 0, 0
        while backups_after_rotation < 1 and time.time() < deadline:
            self._load_docs(self.source_bucket, 500, prefix=f"rot{backups}")
            rotated = (self.internal_passwords(self.backup_node)[0]
                       != first_password)
            self.assert_service_task_done(
                repo, self.start_service_backup(repo, backups == 0),
                f"Backup #{backups + 1} during automatic rotation")
            backups += 1
            backups_after_rotation += int(rotated)
        self.assertGreater(
            backups_after_rotation, 0,
            f"Internal password did not rotate within 180s at a 30s "
            f"interval ({backups} backups ran), so the backups never "
            f"spanned a rotation")

        self.log.info("Step 2: on-demand rotation while a backup runs")
        old = {}

        def rotate_everywhere():
            old.clear()
            for node in nodes:
                old[node.ip] = self.internal_passwords(node)[0]
            for node in nodes:
                self.assert_status(
                    IPCUtils.rotate_internal_credentials(node), 200,
                    f"on-demand rotation on {node.ip}")
            for node in nodes:
                current = self.internal_passwords(node)
                self.assertNotIn(
                    old[node.ip], current,
                    f"{node.ip}: the old internal password is still valid "
                    f"after the rotation and its protection sleep")

        source_items = self.backup_overlapping(
            repo, False, rotate_everywhere,
            "Backup across an on-demand rotation")

        self.log.info("Step 3: old password refused, new one accepted")
        # Polled: the Backup Service learns of the rotation through
        # cbauth, a moment after the cluster manager.
        self.assert_backup_service_status(
            401, "genuine cert with the old internal password",
            cert=genuine,
            auth=(self.INTERNAL_USER, old[self.backup_node.ip]))
        self.assert_backup_service_status(
            200, "genuine cert with the current internal password",
            cert=genuine,
            auth=(self.INTERNAL_USER,
                  self.internal_passwords(self.backup_node)[0]))

        self.log.info("Step 4: restore after rotations")
        target = self.create_restore_bucket("rot_rst")
        self.assert_service_task_done(
            repo, self.start_service_restore(repo, target),
            "Restore after rotation")
        restored = self.wait_for_item_count(target, source_items)
        self.assertEqual(restored, source_items,
                         f"Restored {restored} of {source_items} items")

    def test_backup_service_task_across_ipc_toggle(self):
        """
        Turning the setting on or off at runtime does not disturb a Backup
        Service task that is running, and needs no restart.

        With node-to-node encryption on and clientCertAuth=mandatory:
          1. Setting off: a full backup is confirmed running, the setting
             is turned on and the Backup Service is seen enforcing it, and
             the backup is confirmed still running. It completes.
          2. Setting on: the same for an incremental, with the setting
             turned off and on again.
          3. The certificate alone is refused afterwards, so the toggles
             took effect.
          4. Restore restores every item.
        """
        self._prepare_task_cluster("mandatory")
        forged = self.generate_forged_internal_cert()
        repo = self.create_service_repo("toggle")

        def setting_off():
            self.set_ipc_setting(False)
            self.assert_backup_service_status(
                200, "forged cert alone after turning the setting off",
                cert=forged)

        def setting_on():
            self.set_ipc_setting(True)
            self.assert_backup_service_status(
                401, "forged cert alone after turning the setting on",
                cert=forged)

        def off_then_on():
            setting_off()
            setting_on()

        self.log.info("Step 1: full backup, setting turned on mid-task")
        self.backup_overlapping(repo, True, setting_on,
                                "Full backup across off->on",
                                prepare=setting_off)

        self.log.info("Step 2: incremental, setting off->on mid-task")
        source_items = self.backup_overlapping(
            repo, False, off_then_on, "Incremental across on->off->on")

        self.log.info("Step 3: setting is in force afterwards")
        self.assert_backup_service_refuses_cert_alone(
            forged, what="forged cert after toggles")

        self.log.info("Step 4: restore")
        target = self.create_restore_bucket("tgl_rst")
        self.assert_service_task_done(
            repo, self.start_service_restore(repo, target),
            "Restore after toggles")
        restored = self.wait_for_item_count(target, source_items)
        self.assertEqual(restored, source_items,
                         f"Restored {restored} of {source_items} items")
