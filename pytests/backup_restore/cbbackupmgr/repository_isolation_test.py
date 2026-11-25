"""cbbackupmgr repository isolation tests.

MB-74864: on object stores cbbackupmgr deleted a repository by deleting every
key starting with "<archive>/<repo>" (no trailing '/'), so `remove --repo repo`
also deleted "repo2", "repo_2", "repo-2", ...; the same missing '/' made
`DirectoryExists` report a repository present whenever another one started
with its name. Fixed in 8.5.0-1425 (also 8.0.4-6357, 7.6.13-9434): "MB-74864
Fix Client DeleteDirectory and DirectoryExists".

Both tests check that every command stays inside the repository and archive
it was given, on any store `cbbackup_test` selects (AWS / GCP / Azure /
localstack; unset = local archive, the control):

* test_remove_and_existence_checks_stay_inside_their_repository_and_archive:
  the MB (removing a repository next to siblings that start with its name, in
  the same and other archives), every command on names that only prefix
  existing repositories or archives, a second host whose staging copy still
  lists the removed repository, re-creating it, removing a shorter sibling.
* test_backup_level_operations_stay_inside_their_repository: every other path
  that deletes or rewrites part of a repository (interrupted backup ->
  --purge, interrupted incremental -> --resume, remove --backups with and
  without dependents, merge), plus examine and ranged restores, all next to
  prefix siblings.

After every step: compare everything stored under the test root, per
repository, with the state before; ask `info --json` what each archive holds;
restore repositories and check their docs (each backs up its own collection
with its own doc count).
"""

import json
import shlex

from backup_restore.cbbackupmgr.cbbackupmgr_base import CbBackupMgrBase


class CbBackupMgrRepositoryIsolationTest(CbBackupMgrBase):
    MAIN = "arch"
    TARGET = "repo"
    # Same archive: names starting with TARGET, one TARGET starts with, one unrelated.
    SIBLINGS = ("repo2", "repo_2", "repo-2", "repo.2", "repository", "rep", "other")
    # Exist nowhere; each prefixes an existing repository.
    MISSING = ("re", "repo_", "repo-", "repo.", "repos")
    # Start with MAIN; each holds a TARGET repository.
    SIBLING_ARCHIVES = ("arch2", "arch-old")
    MISSING_ARCHIVE = "arc"

    def setUp(self):
        super().setUp()
        self.bulk_docs = int(self.input.param("bulk_docs", 200000))
        self.repo_names = {self.TARGET, *self.SIBLINGS, *self.MISSING}
        self.collection_of = {}  # (archive, repo) -> collection it backs up

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def _q(self, name):
        return shlex.quote(name)

    def _dataset(self, layout, extra=None):
        """Load one collection per (archive, repo) in `layout`, each with its
        own doc count; `extra` maps more collection names to counts.
        """
        for index, owner in enumerate(layout):
            collection = f"c{index}"
            self.add_collection(collection)
            self.load(collection, self.num_docs + 11 * index)
            self.collection_of[owner] = collection
        for collection, count in (extra or {}).items():
            self.add_collection(collection)
            self.load(collection, count, size=1024)
        self.wait_source()

    def _config(self, archive_name, repo, collections):
        includes = ",".join(self.collection_string(c) for c in collections)
        rc, text = self.cbm(
            f"config -a {self.archive(archive_name)} -r {self._q(repo)} --include-data {includes}", archive_name
        )
        if rc != 0:
            self.fail(f"config of {archive_name}/{repo} failed: {self.tail(text)}")

    def _backup(self, archive_name, repo, extra="", must=True):
        rc, text = self.cbm(
            f"backup -a {self.archive(archive_name)} -r {self._q(repo)} {self.cluster_args()} --no-progress-bar {extra}",
            archive_name,
        )
        if must and rc != 0:
            self.fail(f"backup of {archive_name}/{repo} {extra} failed: {self.tail(text)}")
        return rc, text

    def _expect_views(self, label, expected, view="main"):
        """`expected`: {archive: {repo: [items per backup, None = don't check]}};
        every backup must be complete.
        """
        for archive_name, repos in expected.items():
            listed = self.repo_view(archive_name, view)
            if listed is None:
                continue
            self.check(
                set(listed) == set(repos),
                "INFO",
                f"{label}: info -a {archive_name} ({view}) lists {sorted(listed)}, expected {sorted(repos)}",
            )
            for repo, items in repos.items():
                backups = listed.get(repo)
                if backups is None:
                    continue
                self.check(
                    len(backups) == len(items) and all(complete for _, _, complete, _ in backups),
                    "INFO",
                    f"{label}: {archive_name}/{repo} has backups {backups}, expected {len(items)} complete ones",
                )
                for (name, _, _, got), want in zip(backups, items, strict=False):
                    if want is not None:
                        self.check(
                            got == want,
                            "INFO",
                            f"{label}: backup {name} of {archive_name}/{repo} holds {got} items, expected {want}",
                        )

    def _expect_stored(self, label, snapshot, owners):
        for owner in owners:
            self.check(
                bool(snapshot.get(owner)),
                "PRECONDITION",
                f"{label}: nothing is stored for {self.name_of(owner)}",
            )

    def _expect_gone(self, label, snapshot, owner, sub_path=""):
        prefix = f"{owner[0]}/{owner[1]}/{sub_path}".rstrip("/") + "/"
        left = sorted(path for path in snapshot.get(owner, {}) if path.startswith(prefix))
        self.check(not left, "REMOVE", f"{label}: {len(left)} objects left under {prefix}: {left[:5]}")

    def _restore_all(self, label, owners):
        for archive_name, repo in owners:
            collection = self.collection_of[(archive_name, repo)]
            self.verify_restore(
                f"{label}: {archive_name}/{repo}",
                archive_name,
                repo,
                {collection: self.collections[collection]},
            )

    def _commands_on(self, archive_name, repo, collection):
        archive = self.archive(archive_name)
        name = self._q(repo)
        mapping = f"--map-data {self.source.name}={self.restore_target.name}"
        return (
            ("info", f"info -a {archive} -r {name}"),
            ("backup", f"backup -a {archive} -r {name} {self.cluster_args()} --no-progress-bar"),
            ("restore", f"restore -a {archive} -r {name} {self.cluster_args()} {mapping} --no-progress-bar"),
            (
                "examine",
                f"examine -a {archive} -r {name} --collection-string {self.collection_string(collection)} "
                f"--key {self.doc_key(collection, 0)}",
            ),
            ("remove", f"remove -a {archive} -r {name}"),
        )

    def _expect_rejected(self, label, archive_name, names, collection, view="main", verbs=None):
        """Every command on each of `names` must fail and change nothing; the
        names exist nowhere in `archive_name` (other repositories only start
        with them, or the archive does not exist).
        """
        before = self.snapshot(self.repo_names)
        for name in names:
            for verb, args in self._commands_on(archive_name, name, collection):
                if verbs and verb not in verbs:
                    continue
                rc, text = self.cbm(args, archive_name, view)
                self.check(
                    rc not in (0, None),
                    "EXISTENCE",
                    f"{label}: '{verb}' of {archive_name}/{name} ({view}) succeeded although it does not exist: "
                    f"{self.tail(text)}",
                )
        after = self.snapshot(self.repo_names)
        self.check_untouched(label, before, after)
        for name in names:
            self.check(
                not after.get((archive_name, name)),
                "EXISTENCE",
                f"{label}: objects appeared under {archive_name}/{name}: {sorted(after.get((archive_name, name), {}))[:5]}",
            )

    def _examine_found(self, archive_name, repo, collection, key):
        rc, text = self.cbm(
            f"examine -a {self.archive(archive_name)} -r {self._q(repo)} "
            f"--collection-string {self.collection_string(collection)} --key {key} --json",
            archive_name,
        )
        if rc != 0 or "[" not in text:
            return False, text
        try:
            events = json.loads(text[text.index("[") : text.rindex("]") + 1])
        except ValueError:
            return False, text
        return any("not found" not in event.get("event_description", "") for event in events), text

    # ------------------------------------------------------------------
    # Tests
    # ------------------------------------------------------------------
    def test_remove_and_existence_checks_stay_inside_their_repository_and_archive(self):
        """
        1. arch/{repo, repo2, repo_2, repo-2, repo.2, repository, rep, other},
           arch2/repo, arch-old/repo: one full backup each, of its own
           collection.
        2. info lists every repository with its backup and doc count.
        3. Names that only prefix existing repositories (re, repo_, repo-,
           repo., repos): info / backup / restore / examine / remove fail,
           nothing changes (DirectoryExists).
        4. remove -r repo (MB-74864): only arch/repo goes; siblings, sibling
           archives and archive files stay intact, info lists them, each
           restores its own docs.
        5. Every command on the removed repo fails, nothing changes.
        6. Object stores: via a second host's staging dir (populated before
           the removal) info no longer lists repo; info / backup / restore /
           remove of repo fail without recreating or deleting anything.
        7. config + backup of repo again: works, siblings untouched, restores
           its docs.
        8. remove -r rep (a name the others start with): only rep goes.
        9. Missing archive arc (prefix of existing ones): every command fails,
           nothing is created.
        10. Every remaining repository restores its own docs.
        """
        main, target = self.MAIN, self.TARGET
        layout = [(main, target)] + [(main, s) for s in self.SIBLINGS] + [(a, target) for a in self.SIBLING_ARCHIVES]
        siblings = [owner for owner in layout if owner != (main, target)]

        self.log.info("Step 1: repositories next to prefix siblings, one backup each")
        self._dataset(layout)
        target_coll = self.collection_of[(main, target)]
        for archive_name, repo in layout:
            self._config(archive_name, repo, [self.collection_of[(archive_name, repo)]])
            self._backup(archive_name, repo)

        def expected_views(present):
            views = {}
            for archive_name, repo in present:
                views.setdefault(archive_name, {})[repo] = [self.collections[self.collection_of[(archive_name, repo)]]]
            return views

        self.log.info("Step 2: info lists every repository with its backup")
        self._expect_views("after the first backups", expected_views(layout))
        before = self.snapshot(self.repo_names)
        self._expect_stored("after the first backups", before, layout)

        self.log.info("Step 3: names that only prefix existing repositories")
        self._expect_rejected("missing names", main, self.MISSING, target_coll)

        if self.cloud:
            self.log.info("Step 3b: a second host populates its staging copy of the archive")
            self._expect_views("second host, before the removal", expected_views(layout), view="host2")

        self.log.info("Step 4: remove -r repo (MB-74864)")
        before = self.snapshot(self.repo_names)
        rc, text = self.cbm(f"remove -a {self.archive(main)} -r {target}", main)
        self.check(rc == 0, "REMOVE", f"remove of {main}/{target} failed: {self.tail(text)}")
        after = self.snapshot(self.repo_names)
        self._expect_gone("remove -r repo", after, (main, target))
        self.check_untouched("remove -r repo", before, after, changed_owners={(main, target)})
        self._expect_views("after remove -r repo", expected_views(siblings))
        self._restore_all("after remove -r repo", siblings)

        self.log.info("Step 5: remove -r repo again")
        self._expect_rejected("removed repository", main, [target], target_coll)

        if self.cloud:
            self.log.info("Step 6: the second host's staging copy still has repo")
            self._expect_views("second host, after the removal", expected_views(siblings), view="host2")
            self._expect_rejected(
                "second host", main, [target], target_coll, view="host2", verbs={"info", "backup", "restore", "remove"}
            )

        self.log.info("Step 7: re-create repo")
        before = self.snapshot(self.repo_names)
        self._config(main, target, [target_coll])
        self._backup(main, target)
        after = self.snapshot(self.repo_names)
        self.check_untouched("re-creating repo", before, after, changed_owners={(main, target)})
        self._expect_views("after re-creating repo", expected_views(layout))
        self._restore_all("after re-creating repo", [(main, target)])

        self.log.info("Step 8: remove -r rep")
        before = self.snapshot(self.repo_names)
        rc, text = self.cbm(f"remove -a {self.archive(main)} -r rep", main)
        self.check(rc == 0, "REMOVE", f"remove of {main}/rep failed: {self.tail(text)}")
        after = self.snapshot(self.repo_names)
        self._expect_gone("remove -r rep", after, (main, "rep"))
        self.check_untouched("remove -r rep", before, after, changed_owners={(main, "rep")})
        remaining = [owner for owner in layout if owner != (main, "rep")]
        self._expect_views("after remove -r rep", expected_views(remaining))

        self.log.info("Step 9: a missing archive whose name prefixes existing ones")
        before = self.snapshot(self.repo_names)
        rc, data, text = self.info(self.MISSING_ARCHIVE)
        self.check(
            rc not in (0, None),
            "EXISTENCE",
            f"info -a {self.MISSING_ARCHIVE} succeeded although that archive does not exist: {self.tail(text)}",
        )
        self._expect_rejected("missing archive", self.MISSING_ARCHIVE, [target], target_coll)
        after = self.snapshot(self.repo_names)
        self.check(
            not [owner for owner in after if owner[0] == self.MISSING_ARCHIVE],
            "EXISTENCE",
            f"objects appeared under the missing archive {self.MISSING_ARCHIVE}: "
            f"{[self.name_of(o) for o in after if o[0] == self.MISSING_ARCHIVE]}",
        )
        self.check_untouched("missing archive", before, after)

        self.log.info("Step 10: every remaining repository restores its own documents")
        self._restore_all("at the end", remaining)
        self.finish()

    def test_backup_level_operations_stay_inside_their_repository(self):
        """
        arch/repo backs up its own collection + a bulk one; arch/repo2,
        arch/repo_2, arch2/repo hold a full and an incremental backup each.
        Siblings must stay untouched after every step.

        1. Full backup of repo killed part way -> info shows it incomplete.
        2. backup without --purge / --resume refuses, changes nothing.
        3. backup --purge -> partial backup gone, one complete backup.
        4. Incremental killed part way, then backup --resume -> both complete.
        5. examine finds repo's docs only in repo.
        6. Ranged restores bring back each backup's docs.
        7. remove --backups <full> refused while an incremental depends on it;
           <incremental> removes only that one; then <full> leaves an empty
           repo.
        8. merge of repo2's two backups (local archives; object stores reject
           merge and must stay untouched).
        9. Every sibling restores its own docs.
        """
        main, target = self.MAIN, self.TARGET
        sib_layout = [(main, "repo2"), (main, "repo_2"), ("arch2", target)]
        layout = [(main, target)] + sib_layout
        bulk = "bulk"

        self.log.info("Step 0: dataset, siblings with a full and an incremental backup each")
        self._dataset(layout, extra={bulk: self.bulk_docs})
        target_coll = self.collection_of[(main, target)]
        self._config(main, target, [target_coll, bulk])
        for archive_name, repo in sib_layout:
            self._config(archive_name, repo, [self.collection_of[(archive_name, repo)]])
            self._backup(archive_name, repo)
        sib_items = {}
        for archive_name, repo in sib_layout:
            collection = self.collection_of[(archive_name, repo)]
            first = self.collections[collection]
            self.load(collection, 17, batch="m1_")
            sib_items[(archive_name, repo)] = [first, None]
        self.wait_source()
        for archive_name, repo in sib_layout:
            self._backup(archive_name, repo)
        sib_views = {}
        for (archive_name, repo), items in sib_items.items():
            sib_views.setdefault(archive_name, {})[repo] = items
        base = self.snapshot(self.repo_names)
        self._expect_stored("siblings", base, sib_layout)

        def siblings_untouched(label):
            now = self.snapshot(self.repo_names)
            self.check_untouched(label, base, now, changed_owners={(main, target)})
            return now

        self.log.info("Step 1: full backup of repo killed part way")
        backup_args = f"backup -a {self.archive(main)} -r {target} {self.cluster_args()} --no-progress-bar"
        status = self.interrupt(backup_args, main, self.data_glob(main, target))
        killed = self.check(
            status == "KILLED", "PRECONDITION", f"the full backup of repo was not interrupted: {status}"
        )
        partial = None
        if killed:
            rc, data, text = self.info(main, target)
            backups = self.backups_of(data)
            self.check(
                len(backups) == 1 and backups[0][2] is False,
                "INFO",
                f"after the interrupted backup repo shows {backups}, expected one incomplete backup",
            )
            partial = backups[0][0] if backups else None
            after_kill = siblings_untouched("interrupted full backup")

            self.log.info("Step 2: backup without --purge / --resume")
            rc, text = self._backup(main, target, must=False)
            self.check(
                rc not in (0, None) and "did not finish properly" in text,
                "PURGE",
                f"a backup after the interrupted one did not ask for --purge / --resume: rc={rc} {self.tail(text)}",
            )
            now = self.snapshot(self.repo_names)
            self.check_untouched("refused backup", after_kill, now)
            self.check(
                set(self._data_only(now.get((main, target), {}), (main, target)))
                == set(self._data_only(after_kill.get((main, target), {}), (main, target))),
                "PURGE",
                "the refused backup changed repo",
            )

        self.log.info("Step 3: backup --purge")
        rc, text = self._backup(main, target, extra="--purge" if killed else "", must=False)
        self.check(rc == 0, "PURGE", f"backup --purge failed: {self.tail(text)}")
        now = siblings_untouched("backup --purge")
        if partial:
            self._expect_gone("backup --purge", now, (main, target), partial)
        full_items = self.collections[target_coll] + self.collections[bulk]
        self._expect_views("after backup --purge", {main: {target: [full_items], **sib_views[main]}})

        self.log.info("Step 4: incremental backup killed part way, then --resume")
        self.load(target_coll, 23, batch="m1_")
        self.load(bulk, self.bulk_docs, size=1024, update=True)
        self.wait_source()
        status = self.interrupt(backup_args, main, self.data_glob(main, target))
        resumed = self.check(
            status == "KILLED", "PRECONDITION", f"the incremental backup of repo was not interrupted: {status}"
        )
        rc, text = self._backup(main, target, extra="--resume" if resumed else "", must=False)
        self.check(rc == 0, "RESUME", f"backup --resume failed: {self.tail(text)}")
        siblings_untouched("backup --resume")
        self._expect_views("after backup --resume", {main: {target: [full_items, None], **sib_views[main]}})
        names = self.backup_names(main, target)

        self.log.info("Step 5: examine")
        found, text = self._examine_found(main, target, target_coll, self.doc_key(target_coll, 0))
        self.check(
            found,
            "EXAMINE",
            f"examine did not find {self.doc_key(target_coll, 0)} in {main}/{target}: {self.tail(text)}",
        )
        found, text = self._examine_found(main, target, target_coll, self.doc_key(target_coll, 0, "m1_"))
        self.check(
            found, "EXAMINE", f"examine did not find the incremental document in {main}/{target}: {self.tail(text)}"
        )
        other_coll = self.collection_of[(main, "repo2")]
        found, text = self._examine_found(main, target, other_coll, self.doc_key(other_coll, 0))
        self.check(not found, "EXAMINE", f"examine found repo2's document in {main}/{target}: {self.tail(text)}")
        found, text = self._examine_found(main, "repo2", target_coll, self.doc_key(target_coll, 0))
        self.check(not found, "EXAMINE", f"examine found repo's document in {main}/repo2: {self.tail(text)}")
        siblings_untouched("examine")

        self.log.info("Step 6: ranged restores")
        first_items = {target_coll: self.collections[target_coll] - 23, bulk: self.collections[bulk]}
        all_items = {target_coll: self.collections[target_coll], bulk: self.collections[bulk]}
        if len(names) == 2:
            self.verify_restore(
                "restore of the first backup", main, target, first_items, extra=f"--start {names[0]} --end {names[0]}"
            )
            self.verify_restore(
                "restore of both backups", main, target, all_items, extra=f"--start {names[0]} --end {names[1]}"
            )
        else:
            self.check(False, "PRECONDITION", f"repo has backups {names}, expected two")

        self.log.info("Step 7: remove --backups")
        if len(names) == 2:
            full, incr = names
            before = self.snapshot(self.repo_names)
            rc, text = self.cbm(f"remove -a {self.archive(main)} -r {target} --backups {full}", main)
            self.check(
                rc not in (0, None),
                "REMOVE-BACKUPS",
                f"remove --backups of the full backup succeeded although an incremental depends on it: {self.tail(text)}",
            )
            self.check_untouched("refused remove --backups", before, self.snapshot(self.repo_names))

            rc, text = self.cbm(f"remove -a {self.archive(main)} -r {target} --backups {incr}", main)
            self.check(rc == 0, "REMOVE-BACKUPS", f"remove --backups of the incremental failed: {self.tail(text)}")
            now = siblings_untouched("remove --backups <incremental>")
            self._expect_gone("remove --backups <incremental>", now, (main, target), incr)
            self.check(
                any(path.startswith(f"{main}/{target}/{full}/") for path in now.get((main, target), {})),
                "REMOVE-BACKUPS",
                f"remove --backups {incr} also removed {full}",
            )
            self.verify_restore("restore after removing the incremental", main, target, first_items)

            rc, text = self.cbm(f"remove -a {self.archive(main)} -r {target} --backups {full}", main)
            self.check(rc == 0, "REMOVE-BACKUPS", f"remove --backups of the full backup failed: {self.tail(text)}")
            now = siblings_untouched("remove --backups <full>")
            self._expect_gone("remove --backups <full>", now, (main, target), full)
            self._expect_views("after removing every backup of repo", {main: {target: [], **sib_views[main]}})

        self.log.info("Step 8: merge")
        before = self.snapshot(self.repo_names)
        rc, text = self.cbm(f"merge -a {self.archive(main)} -r repo2 --start oldest --end latest", main)
        after = self.snapshot(self.repo_names)
        if self.cloud:
            self.check(rc not in (0, None), "MERGE", f"merge on an object-store archive succeeded: {self.tail(text)}")
            self.check_untouched("rejected merge", before, after)
        else:
            self.check(rc == 0, "MERGE", f"merge of {main}/repo2 failed: {self.tail(text)}")
            self.check_untouched("merge of repo2", before, after, changed_owners={(main, "repo2")})
            coll2 = self.collection_of[(main, "repo2")]
            sib_views[main]["repo2"] = [self.collections[coll2]]
        self._expect_views("after merge", {main: {target: [], **sib_views[main]}, "arch2": sib_views["arch2"]})

        self.log.info("Step 9: every sibling restores its own documents")
        self._restore_all("at the end", sib_layout)
        self.finish()
