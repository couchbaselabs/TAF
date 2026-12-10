from pytests.security.pkey_passphrase_base import PkeyPassphraseBase


class PkeyPassphraseTest(PkeyPassphraseBase):

    def test_pkey_passphrase_recovery(self):
        """
        The client cert key's passphrase source fails at startup; validating
        the node cert must not stop its retries, and the key recovers on the
        first retry after the source is fixed.

        1. Node certs from a test CA on every node; client certs on every
           node, the target's key encrypted with a passphrase from a script
           or a REST endpoint (passphrase_type). With n2n=True turn on
           clientCertAuth hybrid and node-to-node encryption and check the
           target reaches its peer.
        2. Break the source (failure=wrong|unavailable), restart the target:
           client_cert validation fails and is retried every 5 s.
        3. Validate the node cert key (new node cert upload; with n2n the
           message an upload sends, as an upload is refused then): the
           client_cert retries go on.
        4. Fix the source (rest+unavailable goes through a 404 first): the
           client key loads on the first retry after the fix, and with n2n
           the target can make client TLS connections again.
        5. No more retries once it succeeded.
        6. Reloading the client cert with a wrong plain passphrase is
           refused, and the stored passphrase settings still load the key.
        """
        for server in self.nodes:
            self.load_node_cert(server)
            if server != self.target:
                self.load_plain_client_cert(server)
        self.load_target_client_cert()
        status = self.client_key_status()
        if status != "ok":
            self.fail(f"client_cert key not loaded after upload: {status}")

        if self.n2n:
            self.enable_n2n()
            self.log.info("n2n before failure: " + str(self.wait_for_n2n_state(
                {"dist_connect": "true", "tls_18091": "ok",
                 "pkey_updated": "true"})))

        self.log.info(f"Breaking the {self.passphrase_type} passphrase "
                      f"source ({self.failure}) and restarting "
                      f"{self.target.ip}")
        self.break_passphrase_source()
        offset = self.log_offset()
        self.restart_target()
        self.assert_retries_continue(offset, "after restart")

        if self.n2n:
            # This checks the target's side only: with the key not loaded it
            # can't build client TLS options (tls_client_opts throws
            # cert_and_pkey_not_available) -- the peer is never asked.
            # dist_connect is only logged: the peer reconnects from its side
            # at once, and with clientCertVerification off (default) the
            # target's own dist connection needs no client cert either.
            state = self.wait_for_n2n_state({"pkey_updated": "false"})
            if state["tls_18091"] == "ok":
                self.fail(f"Target built client TLS options with its client "
                          f"key not loaded: {state}")
            self.log.info(f"n2n while failing: {state}")

        self.log.info("Validating the node cert key while client_cert "
                      "retries are pending")
        offset = self.log_offset()
        if self.n2n:
            self.trigger_node_cert_validation()
        else:
            self.load_node_cert(self.target)
        self.wait_for_log(offset, self.NODE_OK,
                          what="node_cert validation")
        offset = self.log_offset()
        self.assert_retries_continue(offset, "after node_cert validation")

        self.log.info("Fixing the passphrase source")
        offset = self.log_offset()
        fixed_at = self.fix_passphrase_source()
        self.assert_recovers_on_first_retry(offset, fixed_at)

        self.assert_no_retries_for(3 * self.RETRY_INTERVAL)

        if self.n2n:
            self.wait_for_log(offset, self.DIST_CLIENT_UPDATED,
                              what="cb_dist client opts update")
            self.log.info("n2n after fix: " + str(self.wait_for_n2n_state(
                {"dist_connect": "true", "tls_18091": "ok",
                 "pkey_updated": "true"})))

        self.log.info("Reloading the client cert with a wrong plain "
                      "passphrase")
        resp = self.util.reload_client_cert(
            self.target, self.util.plain_passphrase("wrong-passphrase"))
        if resp.status_code != 400 or \
                self.BAD_PASSPHRASE_ERROR not in resp.text:
            self.fail(f"Expected 400 '{self.BAD_PASSPHRASE_ERROR}', got "
                      f"{resp.status_code} {resp.text}")
        status = self.client_key_status()
        if status != "ok":
            self.fail(f"client_cert key lost after a refused reload: {status}")
        self.assert_stored_settings_load()
