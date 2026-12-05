"""Helpers shared by the backup/restore security tests.

- cbbackupmgr: backup_restore/security/cbbackupmgr_security.py
- cbcontbk:    backup_restore/continuous_backup/continuous_backup_security.py

Both plant unique random tokens, drive the tools with them, then search for
the tokens everywhere the tools write: logs, support bundles, archive,
continuous backup location, staging/temp dirs, tool output.

* secrets: passwords, passphrases, KMS / object store keys, salts, proxy
  credentials
* repository contents: bucket/scope/collection names, doc keys and values,
  filter expressions

Findings are collected, not asserted one by one, so one run reports every
leak; the test fails at the end if there are any. Per-test coverage:
backup_restore/security/AGENTS.md.
"""

import base64
import os
import posixpath
import shlex
import shutil
import tempfile
import uuid
import zipfile

# 21-byte magic at the start of every Couchbase encrypted-format file
# (see continuous_backup/encrypted_file_validator.py).
ENCRYPTED_MAGIC = b"\x00Couchbase Encrypted\x00"
ENCRYPTED_MAGIC_B64 = base64.b64encode(ENCRYPTED_MAGIC).decode()

# tools-common's fixed replacement for every masked value.
MASK = "*****"

# Flags whose values tools-common (core/log/args.go, v2.1.4, MB-74352) logs
# as MASK. Matched with one or two leading dashes; only two-dash flags take
# an inline '=value'.
MASKED_FLAGS = (
    "p",
    "password",
    "obj-access-key-id",
    "obj-secret-access-key",
    "obj-refresh-token",
    "km-access-key-id",
    "km-secret-access-key",
    "km-refresh-token",
    "passphrase",
    "auth-token",
    "salt",
    "client-cert-password",
    "client-key-password",
    "k",
    "key",
    "collection-string",
    "bucket",
    "include-data",
    "exclude-data",
    "include-buckets",
    "exclude-buckets",
)

# Flags whose values tools-common only wraps in <ud></ud> (user data):
# readable in the log, hashed only in a redacted bundle.
TAGGED_FLAGS = ("u", "username", "filter-keys", "filter-values", "km-key-url")


def masked_markers(cmd):
    """Return the markers a correctly masked log line of `cmd` must contain.

    Per masked flag: '<flag> *****', or '<flag>=*****' for an inline value.
    """
    markers = []
    argv = shlex.split(cmd)
    for index, arg in enumerate(argv):
        if not arg.startswith("-"):
            continue
        if arg.startswith("--") and "=" in arg:
            flag = arg.split("=", 1)[0]
            if flag.lstrip("-") in MASKED_FLAGS:
                markers.append(f"{flag}={MASK}")
            continue
        if arg.lstrip("-") in MASKED_FLAGS and index + 1 < len(argv):
            markers.append(f"{arg} {MASK}")
    return markers


def base64_variants(value):
    """Return substrings that any base64 encoding of `value` contains.

    Independent of surrounding bytes: one per byte alignment, trimmed to the
    4-char groups made only of `value`'s own bytes.
    """
    raw = value.encode()
    variants = set()
    for shift in range(3):
        encoded = base64.b64encode(b"\0" * shift + raw).decode()
        start = 4 if shift else 0
        end = len(encoded) if (shift + len(raw)) % 3 == 0 else len(encoded) - 4
        piece = encoded[start:end]
        if len(piece) >= 8:
            variants.add(piece)
    return variants


class SecurityTokens:
    """Random strings a test plants, each with what it stands for.

    - SECRET: never written anywhere: log, bundle (even unredacted), backup
      file, tool output.
    - CONTENT: repository contents (names, keys, values, filter expressions).
      Not readable on disk wherever the backup is encrypted, nor in the
      archive-level logs (never encrypted).
    - TAGGED: may stay in a log inside <ud></ud> (e.g. a username); must be
      gone from a redacted bundle.

    Tokens made with redact=True, and every TAGGED one, must not survive
    redaction.
    """

    SECRET = "secret"
    CONTENT = "repository content"
    TAGGED = "user data"

    def __init__(self):
        self._tokens = {}

    def new(self, kind, prefix, description, redact=False):
        value = f"{prefix}{uuid.uuid4().hex[:12]}"
        self.add(kind, value, description, redact)
        return value

    def add(self, kind, value, description, redact=False):
        if value:
            self._tokens[str(value)] = (kind, description, redact or kind == self.TAGGED)

    def values(self, *kinds):
        return [value for value, (kind, _, _) in self._tokens.items() if kind in kinds]

    def redactable(self):
        """Return tokens that must not appear in a redacted bundle."""
        return [value for value, (kind, _, redact) in self._tokens.items() if redact or kind == self.SECRET]

    def with_base64(self, *kinds):
        """Return {searchable string: token it stands for}, base64 forms included."""
        searchable = {}
        for value in self.values(*kinds):
            searchable[value] = value
            for variant in base64_variants(value):
                searchable[variant] = value
        return searchable

    def describe(self, value):
        kind, description, _ = self._tokens.get(value, ("?", "unknown token", False))
        return f"{description} [{kind}]"


class LeakFindings:
    """Soft assertions: each failed check is logged and kept for the end.

    `key` lets a broad scan skip what a narrower check already reported (e.g.
    the same token leaked in the same file).
    """

    def __init__(self, log):
        self.log = log
        self.items = []
        self.checks = 0
        self._keys = set()

    def check(self, ok, area, message, key=None):
        self.checks += 1
        if not ok:
            self.add(area, message, key)
        return ok

    def seen(self, key):
        return key in self._keys

    def add(self, area, message, key=None):
        """Record a finding, unless every `key` (one hashable or a list) was seen."""
        if key is not None:
            keys = key if isinstance(key, list) else [key]
            if all(k in self._keys for k in keys):
                return
            self._keys.update(keys)
        self.items.append((area, message))
        self.log.error(f"SECURITY FINDING [{area}] {message}")

    def summary(self):
        lines = [f"{len(self.items)} security finding(s) in {self.checks} checks:"]
        for index, (area, message) in enumerate(self.items, 1):
            lines.append(f"{index}. [{area}] {message}")
        return "\n".join(lines)


class BackupSecurityHelpers:
    """Mixin for the security tests.

    Call sec_init() in setUp, sec_cleanup() in tearDown; sec_finish() ends the
    test. Remote work goes through `shell` (RemoteMachineShellConnection to the
    node the tools run on). Files are grepped on the node; zip bundles are
    copied back and opened locally.
    """

    def sec_init(self, shell):
        self.sec_shell = shell
        self.sec_tokens = SecurityTokens()
        self.sec_findings = LeakFindings(self.log)
        # (label, stdout + stderr) per tool command, checked for echoed secrets
        self.sec_outputs = []
        self.sec_node_dir = f"/tmp/taf_security_{uuid.uuid4().hex[:10]}"
        self.sec_local_dir = tempfile.mkdtemp(prefix="taf_security_")
        shell.execute_command(f"mkdir -p {self.sec_node_dir}")

    def sec_cleanup(self):
        try:
            self.sec_shell.execute_command(f"rm -rf {self.sec_node_dir}")
        except Exception as e:
            self.log.warning(f"Could not remove {self.sec_node_dir}: {e}")
        shutil.rmtree(self.sec_local_dir, ignore_errors=True)

    def sec_finish(self):
        """Fail the test if any check failed, listing every finding."""
        self.log.info(f"Security checks run: {self.sec_findings.checks}, findings: {len(self.sec_findings.items)}")
        if self.sec_findings.items:
            self.fail(self.sec_findings.summary())

    # ------------------------------------------------------------------
    # Running commands
    # ------------------------------------------------------------------
    def sec_run(self, cmd, label=None, timeout=1800, env=None):
        """Run a tool command on the node; keep its output for sec_check_outputs().

        `env`: dict of environment variables for this command only.
        """
        full_cmd = cmd
        if env:
            full_cmd = "{} {}".format(" ".join(f"{k}={shlex.quote(v)}" for k, v in env.items()), cmd)
        output, error = self.sec_shell.execute_command(full_cmd, timeout=timeout)
        self.sec_outputs.append((label or cmd, "\n".join(output + error)))
        return output, error

    def sec_put(self, path, text):
        """Write `text` to `path` on the node (any content, any quoting)."""
        encoded = base64.b64encode(text.encode()).decode()
        self.sec_shell.execute_command(
            f"mkdir -p {posixpath.dirname(path)} && echo {encoded} | base64 -d > {path}", debug=False
        )
        return path

    def sec_line_count(self, path):
        output, _ = self.sec_shell.execute_command(f"test -f {path} && wc -l < {path} || echo 0", debug=False)
        try:
            return int(output[0].strip())
        except (IndexError, ValueError):
            return 0

    def sec_lines_after(self, path, count):
        output, _ = self.sec_shell.execute_command(f"test -f {path} && tail -n +{count + 1} {path}", debug=False)
        return output

    def sec_exists(self, path):
        output, _ = self.sec_shell.execute_command(f"test -e {path} && echo PRESENT || echo ABSENT", debug=False)
        return any("PRESENT" in line for line in output)

    def sec_list(self, pattern):
        output, _ = self.sec_shell.execute_command(f"ls -d {pattern} 2>/dev/null", debug=False)
        return [line.strip() for line in output if line.strip()]

    def sec_file_count(self, root):
        output, _ = self.sec_shell.execute_command(f"find {root} -type f 2>/dev/null | wc -l", debug=False)
        try:
            return int(output[0].strip())
        except (IndexError, ValueError):
            return 0

    def sec_interrupt(self, cmd, ready_glob, max_wait=900, env=None):
        """Run `cmd` in the background; kill -9 it mid-run, once `ready_glob` matches.

        Return "KILLED", "FINISHED <rc>" (ended before the glob matched) or
        "TIMEOUT" (killed after `max_wait` seconds).
        """
        prefix = ""
        if env:
            prefix = " ".join(f"{k}={shlex.quote(v)}" for k, v in env.items()) + " "
        name = uuid.uuid4().hex[:8]
        script = self.sec_put(
            f"{self.sec_node_dir}/interrupt_{name}.sh",
            "\n".join(
                [
                    "#!/bin/bash",
                    f"{prefix}{cmd} > {self.sec_node_dir}/interrupt_{name}.out 2>&1 &",
                    "P=$!",
                    f"end=$((SECONDS + {max_wait}))",
                    "while kill -0 $P 2>/dev/null; do",
                    f'  if compgen -G "{ready_glob}" > /dev/null; then',
                    "    kill -9 $P; wait $P 2>/dev/null; echo KILLED; exit 0",
                    "  fi",
                    "  if [ $SECONDS -ge $end ]; then",
                    "    kill -9 $P; wait $P 2>/dev/null; echo TIMEOUT; exit 0",
                    "  fi",
                    "  sleep 0.02",
                    "done",
                    'wait $P; echo "FINISHED $?"',
                    "",
                ]
            ),
        )
        output, _ = self.sec_shell.execute_command(f"bash {script}", timeout=max_wait + 120)
        status = output[-1].strip() if output else "FINISHED ?"
        tool_output, _ = self.sec_shell.execute_command(
            f"tail -5 {self.sec_node_dir}/interrupt_{name}.out", debug=False
        )
        self.sec_outputs.append((f"interrupted: {cmd}", "\n".join(tool_output)))
        self.log.info(f"Interrupt of '{cmd}' (ready when {ready_glob} exists): {status}")
        return status

    # ------------------------------------------------------------------
    # Searching
    # ------------------------------------------------------------------
    def _sec_values_file(self, values):
        return self.sec_put(f"{self.sec_node_dir}/values_{uuid.uuid4().hex[:8]}.txt", "\n".join(sorted(values)) + "\n")

    def sec_grep(self, roots, searchable, exclude_prefixes=()):
        """Grep every file under `roots`; return {file path: set of tokens found}.

        `searchable`: {string to look for: token it stands for}. Matches in
        paths starting with an `exclude_prefixes` entry are dropped.
        """
        roots = [root for root in roots if root]
        if not roots or not searchable:
            return {}
        values_file = self._sec_values_file(searchable.keys())
        output, _ = self.sec_shell.execute_command(
            "grep -raoF -f {} -- {} 2>/dev/null | sort -u".format(values_file, " ".join(roots)),
            timeout=3600,
            debug=False,
        )
        hits = {}
        for line in output:
            if ":" not in line:
                continue
            path, found = line.rsplit(":", 1)
            if found not in searchable:
                continue
            if any(path.startswith(prefix) for prefix in exclude_prefixes):
                continue
            hits.setdefault(path, set()).add(searchable[found])
        return hits

    def sec_paths_naming(self, roots, values):
        """Return every path under `roots` whose name contains one of `values`."""
        roots = [root for root in roots if root]
        if not roots or not values:
            return []
        values_file = self._sec_values_file(values)
        output, _ = self.sec_shell.execute_command(
            "find {} 2>/dev/null | grep -F -f {}".format(" ".join(roots), values_file), timeout=1800, debug=False
        )
        return [line.strip() for line in output if line.strip()]

    def sec_is_encrypted_file(self, path):
        output, _ = self.sec_shell.execute_command(f"head -c {len(ENCRYPTED_MAGIC)} {path} | base64 -w 0", debug=False)
        return "".join(output).strip() == ENCRYPTED_MAGIC_B64

    def sec_modes(self, root, min_depth=1):
        """Return [(mode, type 'f'/'d'/..., path)] for everything under `root`."""
        output, _ = self.sec_shell.execute_command(
            f"find {root} -mindepth {min_depth} -printf '%m %y %p\\n' 2>/dev/null", timeout=1800, debug=False
        )
        entries = []
        for line in output:
            parts = line.split(" ", 2)
            if len(parts) == 3 and parts[0].isdigit():
                entries.append((int(parts[0], 8), parts[1], parts[2]))
        return entries

    def sec_fetch(self, remote_path):
        """Copy a node file to the local scratch dir and return its path."""
        staged = f"{self.sec_node_dir}/fetch_{uuid.uuid4().hex[:6]}_{posixpath.basename(remote_path)}"
        self.sec_shell.execute_command(f"cp {remote_path} {staged} && chmod 644 {staged}")
        local = os.path.join(self.sec_local_dir, posixpath.basename(staged))
        sftp = self.sec_shell._ssh_client.open_sftp()
        try:
            sftp.get(staged, local)
        finally:
            sftp.close()
        return local

    @staticmethod
    def sec_zip_hits(local_zip, searchable):
        """Return {entry name: set of tokens} for a zip's decompressed entries."""
        hits = {}
        with zipfile.ZipFile(local_zip) as bundle:
            for name in bundle.namelist():
                data = bundle.read(name)
                for value, token in searchable.items():
                    if value.encode() in data:
                        hits.setdefault(name, set()).add(token)
        return hits

    # ------------------------------------------------------------------
    # Checks
    # ------------------------------------------------------------------
    def sec_describe_hits(self, hits, limit=6):
        parts = []
        for path in sorted(hits)[:limit]:
            parts.append("{}: {}".format(path, ", ".join(sorted(self.sec_tokens.describe(t) for t in hits[path]))))
        if len(hits) > limit:
            parts.append(f"... and {len(hits) - limit} more file(s)")
        return "; ".join(parts)

    def sec_check_log_line(self, label, log_path, new_lines, subcommand, cmd, check_content):
        """Check what one command appended to a plaintext log.

        It was logged, every masked flag shows MASK, and it holds no planted
        secret (nor, with `check_content`, repository content). Return the
        logged '(Cmd) <subcommand> ...' line, or None.
        """
        text = "\n".join(new_lines)
        cmd_lines = [line for line in new_lines if f"(Cmd) {subcommand} " in line]
        if not self.sec_findings.check(
            bool(cmd_lines),
            "PRECONDITION",
            f"{label}: no '(Cmd) {subcommand}' line was added to {log_path}, so this probe "
            f"checked nothing. Command: {cmd}",
        ):
            return None
        logged = cmd_lines[0]
        for marker in masked_markers(cmd):
            self.sec_findings.check(
                marker in logged,
                "MASKING",
                f"{label}: expected '{marker}' in the logged command line of {log_path}, got: {logged.strip()}",
            )
        for token in self.sec_tokens.values(SecurityTokens.SECRET):
            if token not in text:
                self.sec_findings.checks += 1
                continue
            sample = [line.strip() for line in new_lines if token in line][:2]
            self.sec_findings.check(
                False,
                "SECRET-WRITTEN",
                f"{label}: {self.sec_tokens.describe(token)} is written in clear text to {log_path}: {sample}",
                key=("SECRET-WRITTEN", token, log_path),
            )
        if check_content:
            for value, token in self.sec_tokens.with_base64(SecurityTokens.CONTENT).items():
                if value not in text:
                    self.sec_findings.checks += 1
                    continue
                form = "" if value == token else " (base64)"
                sample = [line.strip() for line in new_lines if value in line][:2]
                self.sec_findings.check(
                    False,
                    "CONTENT-IN-PLAINTEXT",
                    f"{label}: {self.sec_tokens.describe(token)}{form} is written in clear text to {log_path}: "
                    f"{sample}",
                    key=("CONTENT-IN-PLAINTEXT", token, log_path),
                )
        return logged

    def sec_scan(self, label, roots, kinds, area, why, exclude_prefixes=(), with_base64=False, skip_tokens=()):
        """Report each file under `roots` holding a token of `kinds`.

        Once per (area, token, file) per test; `why` (why the file must not hold
        it) goes in the report. `skip_tokens` are not looked for. Return {file
        path: set of tokens}.
        """
        searchable = (
            self.sec_tokens.with_base64(*kinds)
            if with_base64
            else {value: value for value in self.sec_tokens.values(*kinds)}
        )
        searchable = {value: token for value, token in searchable.items() if token not in skip_tokens}
        hits = self.sec_grep(roots, searchable, exclude_prefixes)
        for path, tokens in sorted(hits.items()):
            fresh = [token for token in sorted(tokens) if not self.sec_findings.seen((area, token, path))]
            if fresh:
                self.sec_findings.add(
                    area,
                    "{}: {} holds {}. {}".format(
                        label, path, ", ".join(self.sec_tokens.describe(t) for t in fresh), why
                    ),
                    key=[(area, token, path) for token in fresh],
                )
        return hits

    def sec_check_outputs(self):
        """Check that no tool command echoed a planted secret."""
        secrets = self.sec_tokens.values(SecurityTokens.SECRET)
        for label, output in self.sec_outputs:
            leaked = [token for token in secrets if token in output]
            self.sec_findings.check(
                not leaked,
                "SECRET-IN-OUTPUT",
                "'{}' printed {}".format(label, ", ".join(self.sec_tokens.describe(t) for t in leaked)),
            )

    def sec_check_bundle(self, label, remote_zip, searchable, area, what):
        """Open a support bundle and report every entry holding a token."""
        local = self.sec_fetch(remote_zip)
        hits = self.sec_zip_hits(local, searchable)
        self.sec_findings.check(not hits, area, f"{label}: {what} {remote_zip} contains {self.sec_describe_hits(hits)}")
        return hits

    def sec_check_no_world_access(self, label, root, log_files_only=False):
        """Check world access under `root`.

        Nothing world-writable, no directory world-accessible, no log file
        world-readable.
        """
        for mode, kind, path in self.sec_modes(root):
            is_log = kind == "f" and path.endswith(".log")
            if log_files_only and not is_log:
                continue
            self.sec_findings.check(
                not mode & 0o002, "PERMISSIONS", f"{label}: {path} is world-writable (mode {mode:o})"
            )
            if kind == "d" and not log_files_only:
                self.sec_findings.check(
                    not mode & 0o005, "PERMISSIONS", f"{label}: directory {path} is world-accessible (mode {mode:o})"
                )
            if is_log:
                self.sec_findings.check(
                    not mode & 0o004, "PERMISSIONS", f"{label}: log file {path} is world-readable (mode {mode:o})"
                )

    # ------------------------------------------------------------------
    # Test data
    # ------------------------------------------------------------------
    def sec_load_docs(
        self,
        bin_dir,
        host,
        bucket,
        user,
        password,
        scope,
        collection,
        key_prefix,
        num_bulk,
        value_token,
        num_value_docs,
        tls,
        start=0,
    ):
        """Load docs into `scope`.`collection`.

        `num_bulk` JSON docs keyed '<key_prefix><n>' via cbc-pillowfight, then
        `num_value_docs` keyed '<key_prefix>v<n>' whose value holds
        '<value_token>_<n>'.
        """
        scheme = "couchbases" if tls else "couchbase"
        conn = f"{scheme}://{host}/{bucket}" + ("?ssl=no_verify" if tls else "")
        lines = ["#!/bin/bash", "set -u"]
        if num_bulk:
            lines.append(
                f"{bin_dir}/cbc-pillowfight -U '{conn}' -u {user} -P {shlex.quote(password)} "
                f"-I {num_bulk} -t 4 -m 256 -M 256 -B 100 --populate-only -J "
                f"--key-prefix={key_prefix} --collection {scope}.{collection} -Dtimeout=30 "
                "> /dev/null 2>&1 || echo PILLOWFIGHT_FAILED"
            )
        if num_value_docs:
            lines += [
                f"for i in $(seq {start} {start + num_value_docs - 1}); do",
                f'  printf \'{{"sec":"{value_token}_%d","n":%d}}\' $i $i | '
                f"{bin_dir}/cbc-create -U '{conn}' -u {user} -P {shlex.quote(password)} --scope {scope} "
                f"--collection {collection} {key_prefix}v$i > /dev/null 2>&1 "
                "|| echo CREATE_FAILED_$i",
                "done",
            ]
        lines.append("echo LOAD_DONE")
        script = self.sec_put(f"{self.sec_node_dir}/load_{uuid.uuid4().hex[:8]}.sh", "\n".join(lines) + "\n")
        output, _ = self.sec_shell.execute_command(f"bash {script}", timeout=3600)
        failed = [line for line in output if "FAILED" in line]
        if failed or not any("LOAD_DONE" in line for line in output):
            self.fail(f"Loading documents into {bucket}.{scope}.{collection} failed: {output[-10:]}")
