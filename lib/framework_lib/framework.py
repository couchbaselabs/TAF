import faulthandler
import os
import re
import requests
import sys
import threading
from argparse import ArgumentParser
from glob import glob
from os.path import basename, exists, isdir, sep, splitext
from signal import signal, SIGINT, SIGTERM
from unittest import TestLoader
from xml.dom.minidom import parse as xml_parse

from platform_constants import taf
from sirius_client_framework.sirius_setup import SiriusSetup


class Parameters:
    ABORTED = False
    # Exit code the shutdown guard reports if it has to bypass sys.exit().
    # Kept in sync with testrunner's exit_status via HelperLib.set_exit_code().
    EXIT_CODE = 0


class HelperLib(object):

    _shutdown_guard_armed = False

    def __init__(self):
        pass

    @staticmethod
    def print_and_exit(msg=None, exit_code=0):
        if msg is not None:
            print("Error: %s" % msg)
        sys.exit(exit_code)

    @staticmethod
    def set_exit_code(exit_code):
        """
        Record the run's exit status so the shutdown guard can preserve it
        when it has to hard-exit instead of unwinding through sys.exit().
        """
        Parameters.EXIT_CODE = exit_code

    @staticmethod
    def arm_shutdown_guard():
        """
        Protect the run from hanging forever during interpreter shutdown.

        Tests that delete / recreate buckets while SDK clients and remote
        shells are live can strand a TaskManager worker blocked on network I/O.
        Those workers are NON-daemon (CPython >= 3.9 no longer daemonises
        ThreadPoolExecutor threads), so threading._shutdown() joins every one
        of them: testrunner's sys.exit() never returns and the job freezes
        after the final Summary, needing a manual Jenkins abort.

        A stuck thread cannot be joined or made daemon after the fact, so the
        only reliable escape is to run just before the join phase.
        threading._register_atexit callbacks fire at the *start* of
        threading._shutdown, ahead of the non-daemon join loop, so we dump
        whatever is still alive (to identify the leaker for a targeted fix)
        and then hard-exit with the run's real status.

        Safe to call more than once; only the first call arms the guard.
        """
        if HelperLib._shutdown_guard_armed:
            return
        if not hasattr(threading, "_register_atexit"):
            # Python < 3.9 - no pre-join hook available.
            return

        # Registration order matters. threading._shutdown() runs its atexit
        # callbacks in REVERSE registration order, and the callback that
        # actually hangs is concurrent.futures.thread._python_exit, which joins
        # every pool worker ever created. It is registered when that module is
        # first imported, so importing it here - before we register - keeps it
        # ahead of us in the list and therefore behind us when the list is
        # reversed. Arm the guard after that import and we run first; arm it
        # before and _python_exit hangs the process before we are ever called.
        import concurrent.futures.thread  # noqa: F401

        HelperLib._shutdown_guard_armed = True

        def _on_shutdown():
            alive = [t for t in threading.enumerate()
                     if t is not threading.current_thread()
                     and t.is_alive() and not t.daemon]
            if not alive:
                return
            # os._exit() below skips buffer flushing, so write to stderr (where
            # faulthandler also writes) and flush explicitly - otherwise the
            # one message explaining the hard exit is the thing that gets lost.
            print("Critical:: %d non-daemon thread(s) still alive at "
                  "interpreter shutdown %s - dumping tracebacks and forcing "
                  "exit to avoid an indefinite join hang"
                  % (len(alive), [t.name for t in alive]),
                  file=sys.stderr, flush=True)
            faulthandler.dump_traceback()
            for stream in (sys.stdout, sys.stderr):
                try:
                    stream.flush()
                except Exception:
                    pass
            # Reporting, cbcollect and Sirius teardown have all completed by
            # this point, so there is nothing left to lose by skipping the
            # join.
            os._exit(Parameters.EXIT_CODE)

        threading._register_atexit(_on_shutdown)

    # Callables run first when the run is killed (e.g. a Jenkins abort). Jenkins
    # follows SIGTERM with SIGKILL a few seconds later, before tearDown() gets
    # to them, so register here anything that keeps costing money if a test
    # dies with it alive. Each callback must be quick (a few API calls, no
    # polling) and must not need the main thread.
    _abort_callbacks = []

    @staticmethod
    def register_abort_callback(callback):
        if callback not in HelperLib._abort_callbacks:
            HelperLib._abort_callbacks.append(callback)

    @staticmethod
    def unregister_abort_callback(callback):
        if callback in HelperLib._abort_callbacks:
            HelperLib._abort_callbacks.remove(callback)

    @staticmethod
    def run_abort_callbacks():
        # Newest first, like a stack of acquired resources. Snapshot the list:
        # a callback may unregister itself.
        for callback in reversed(list(HelperLib._abort_callbacks)):
            try:
                callback()
            except Exception as e:
                print("Critical:: abort cleanup %r failed: %s" % (callback, e),
                      flush=True)

    @staticmethod
    def handle_kill_signal(signum, frame):
        print(f"Critical:: Abrupt termination due to signal {signum}")
        Parameters.ABORTED = True
        HelperLib.set_exit_code(signum)
        HelperLib.run_abort_callbacks()
        HelperLib.cleanup()
        sys.exit(signum)

    @staticmethod
    def register_signal_handlers():
        signal(SIGINT, HelperLib.handle_kill_signal)
        signal(SIGTERM, HelperLib.handle_kill_signal)

    @staticmethod
    def cleanup():
        SiriusSetup.terminate_sirius()
        SiriusSetup.stop_sirius_docker()

    @staticmethod
    def validate_python_version(current_version):
        min_sup_maj_ver, min_sup_minor_ver = taf.min_python_version.split(".")
        max_sup_maj_ver, max_sup_minor_ver = taf.max_python_version.split(".")
        min_sup_maj_ver = int(min_sup_maj_ver)
        min_sup_minor_ver = int(min_sup_minor_ver)
        max_sup_maj_ver = int(max_sup_maj_ver)
        max_sup_minor_ver = int(max_sup_minor_ver)
        curr_maj_ver = int(current_version.major)
        curr_minor_ver = int(current_version.minor)
        if curr_maj_ver < min_sup_maj_ver or curr_maj_ver > max_sup_maj_ver:
            return False
        if curr_maj_ver == min_sup_maj_ver \
                and curr_minor_ver < min_sup_minor_ver:
            return False
        return True

    @staticmethod
    def parse_cmd_line_options():
        parser = ArgumentParser(description="TAF - Test Automation Framework")
        parser.add_argument("-q", action="store_false", dest="verbose")

        parser.add_argument("-i", "--ini", dest="ini", required=True,
                            help="Path to .ini file containing server "
                                 "information,e.g -i tmp/local.ini")
        parser.add_argument("-c", "--config", dest="conf",
                            help="Config file name (located in the conf "
                                 "subdirectory), e.g -c py-view.conf")
        parser.add_argument("-t", "--test", dest="testcase",
                            help="Test name (multiple -t options add more "
                                 "tests) e.g -t "
                                 "performance.perf.DiskDrainRate")
        parser.add_argument("-m", "--mode", dest="mode", default="rest",
                            help="Use java for Java SDK, rest for rest APIs.")
        parser.add_argument("-d", "--include_tests", dest="include_tests",
                            help="Value can be 'failed' (or) 'passed' (or) "
                                 "'failed=<junit_xml_path (or) "
                                 "jenkins_build_url>' (or) "
                                 "'passed=<junit_xml_path or "
                                 "jenkins_build_url>' (or) "
                                 "'file=<filename>' (or) '<regular "
                                 "expression>' to include tests in the run. "
                                 "Use -g option to search "
                                 "entire conf files. e.g. -d 'failed' or -d "
                                 "'failed=report.xml' or -d "
                                 "'^2i.*nodes_init=2.*'")
        parser.add_argument("-e", "--exclude_tests", dest="exclude_tests",
                            help="Value can be 'failed' (or) 'passed' (or) "
                                 "'failed=<junit_xml_path (or) "
                                 "jenkins_build_url>' (or) "
                                 "'passed=<junit_xml_path (or) "
                                 "jenkins_build_url>' or 'file=<filename>' "
                                 "(or) '<regular expression>' "
                                 "to exclude tests in the run. Use -g "
                                 "option to search entire conf "
                                 "files. e.g. -e 'passed'")
        parser.add_argument("-r", "--rerun", dest="rerun",
                            help="Rerun fail or pass tests with given "
                                 "=count number of times maximum. "
                                 "\ne.g. -r 'fail=3'")
        parser.add_argument("-g", "--globalsearch",
                            dest="globalsearch", default="",
                            help="Option to get tests from given conf file "
                                 "path pattern, "
                                 "like conf/**/*.conf. Useful for include "
                                 "or exclude conf files to "
                                 "filter tests. e.g. -g 'conf/**/.conf'")

        parser.add_argument("-p", "--params", dest="params", default="",
                            help="Optional key=value parameters, "
                                 "comma-separated -p k=v,k2=v2,...")
        parser.add_argument("-n", "--noop", action="store_true",
                            help="NO-OP - emit test names, but don't "
                                 "actually run them e.g -n true")
        parser.add_argument("-l", "--log-level",
                            dest="loglevel", default="INFO",
                            choices=["DEBUG", "INFO", "WARNING", "CRITICAL"])
        parser.add_argument("-jdl", "--launch_java_doc_loader", action="store_true",
                            dest="launch_java_doc_loader", default=False,
                            help="If enabled, will start Java:DocLoader in bg")
        parser.add_argument("--launch_sirius_process", action="store_true",
                            dest="launch_sirius_process", default=False,
                            help="If enabled, will start Sirius as subprocess")
        parser.add_argument("--launch_sirius_docker", action="store_true",
                            dest="launch_sirius_docker", default=False,
                            help="If enabled, will start Sirius as subprocess")
        parser.add_argument("-surl", "--sirius_url", dest="sirius_url",
                            default="http://localhost:4000",
                            help="Target")
        options = parser.parse_args()

        # Validate input options
        if not exists(options.ini):
            sys.exit("ini file {0} not found".format(options.ini))

        if not options.testcase and not options.conf and not \
                options.globalsearch and not options.include_tests and \
                not options.exclude_tests:
            parser.error(
                "Please specify a configuration file (-c) or a test case "
                "(-t) or a globalsearch (-g) option.")
            parser.print_help()

        return options

    def locate_conf_file(self, filename):
        print("Filename: %s" % filename)
        if filename:
            if exists(filename):
                return open(filename)
            if exists("conf{0}{1}".format(sep, filename)):
                return open("conf{0}{1}".format(sep, filename))
            return None

    def append_test(self, tests, name):
        prefix = ".".join(name.split(".")[0:-1])
        """
            Some tests carry special chars, need to skip it
        """
        if "test_restore_with_filter_regex" not in name and \
                "test_restore_with_rbac" not in name and \
                "test_backup_with_rbac" not in name and \
                name.find('*') > 0:
            for t in TestLoader().loadTestsFromName(name.rstrip('.*')):
                tests.append(prefix + '.' + t._testMethodName)
        else:
            tests.append(name)

    def parse_conf_file(self, filename, tests, params):
        """Parse a configuration file.
        Configuration files contain information and parameters about test execution.
        Should follow the following order:

        Part1: Tests to execute.
        Part2: Parameters to override the defaults.

        @e.x:
            TestModuleName1:
                TestName1
                TestName2
                ....
            TestModuleName2.TestName3
            TestModuleName2.TestName4
            ...

            params:
                items=4000000
                num_creates=400000
                ....
        """
        f = self.locate_conf_file(filename)
        if not f:
            self.print_and_exit("Unable to locate config file: " + filename)
        prefix = None
        for line in f:
            stripped = line.strip()
            if stripped.startswith("#") or len(stripped) <= 0:
                continue
            if stripped.endswith(":"):
                prefix = stripped.split(":")[0]
                print("Prefix: %s" % prefix)
                continue
            name = stripped
            if prefix and prefix.lower() == "params":
                args = stripped.split("=", 1)
                if len(args) == 2:
                    params[args[0]] = args[1]
                continue
            elif line.startswith(" ") and prefix:
                name = prefix + "." + name
            prefix = ".".join(name.split(",")[0].split('.')[0:-1])
            self.append_test(tests, name)

        # If spec parameter isn't defined, testrunner uses the *.conf
        # filename for
        # the spec value
        if 'spec' not in params:
            params['spec'] = splitext(basename(filename))[0]

        params['conf_file'] = filename

    def parse_global_conf_file(self, dirpath, tests, params):
        print("dirpath=" + dirpath)
        if isdir(dirpath):
            dirpath = dirpath + sep + "**" + sep + "*.conf"
            print("Global filespath=" + dirpath)

        for t_file in glob(dirpath):
            self.parse_conf_file(t_file, tests, params)

    def check_if_exists(self, test_list, test_line):
        new_test_line = ''.join(sorted(test_line))
        for t in test_list:
            t1 = ''.join(sorted(t))
            if t1 == new_test_line:
                return True, t
        return False, ""

    def filter_fields(self, testname, run_params=""):
        # Fields whose values come from this run's own global '-p'/
        # run_params rather than identifying a specific test case. When
        # a test name is recycled from a previous run's report (-d
        # failed=<url>/passed=<url>), these must be dropped so the
        # current run's own global values aren't duplicated/left stale
        # alongside them, which otherwise desyncs merge_reports.py's
        # dedup key between rerun generations.
        # GROUP/EXCLUDE_GROUP are excluded from that stripping: unlike
        # e.g. ini/cluster_name, they aren't a value that's the same for
        # every test - they're per-test selector tags that testrunner.py
        # itself later checks are present on each individual test's own
        # params before running it. Stripping them here because the
        # global -p also carries a GROUP= filter left every recycled
        # test with none, so testrunner.py skipped it as "group
        # requested but test has no group" and 0 tests ever reran.
        run_param_fields = [param.split("=")[0].strip()
                            for param in run_params.split(",") if param
                            and param.split("=")[0].strip()
                            not in ("GROUP", "EXCLUDE_GROUP")]
        if "logs_folder:" in testname:
            testwords = testname.split(",")
            line = ""
            for fw in testwords:
                if not fw.startswith("logs_folder") \
                        and not fw.startswith("conf_file") \
                        and not fw.startswith("cluster_name:") \
                        and not fw.startswith("ini:") \
                        and not fw.startswith("case_number:") \
                        and not fw.startswith("num_nodes:") \
                        and not fw.startswith("spec:") \
                        and not fw.startswith("get-cbcollect-info:") \
                        and not fw.startswith("infra_log_level:") \
                        and not fw.startswith("log_level:") \
                        and not any(fw.startswith(rp + ":")
                                    for rp in run_param_fields):
                    line = line + fw.replace(":", "=", 1)
                    if fw != testwords[-1]:
                        line = line + ","
            return line
        else:
            testwords = testname.split(",")
            line = []
            for fw in testwords:
                if not fw.startswith("logs_folder=") \
                        and not fw.startswith("conf_file=") \
                        and not fw.startswith("cluster_name=") \
                        and not fw.startswith("ini=") \
                        and not fw.startswith("case_number=") \
                        and not fw.startswith("num_nodes=") \
                        and not fw.startswith("spec=")\
                        and not fw.startswith("get-cbcollect-info=") \
                        and not fw.startswith("infra_log_level=") \
                        and not fw.startswith("log_level=") \
                        and not any(fw.startswith(rp + "=")
                                    for rp in run_param_fields):
                    line.append(fw)
            return ",".join(line)

    def transform_and_write_to_file(self, tests_list, filename,
                                    run_params=""):
        new_test_list = []
        for test in tests_list:
            line = self.filter_fields(test, run_params)
            line = line.rstrip(",")
            isexisted, _ = self.check_if_exists(new_test_list, line)
            if not isexisted:
                new_test_list.append(line)

        with open(filename, "w+") as fp:
            for line in new_test_list:
                fp.writelines(line + "\n")
        return new_test_list

    def parse_junit_result_xml(self, filepath="", run_params=""):
        if filepath.startswith("http://") or filepath.startswith(
                "https://"):
            return self.parse_testreport_result_xml(filepath, run_params)
        if filepath == "":
            filepath = "logs/**/*.xml"
        print("Loading result data from " + filepath)
        xml_files = glob(filepath)
        passed_tests = []
        failed_tests = []
        for xml_file in xml_files:
            print("-- " + xml_file + " --")
            doc = xml_parse(xml_file)
            testsuitelem = doc.getElementsByTagName("testsuite")
            for ts in testsuitelem:
                testcaseelem = ts.getElementsByTagName("testcase")
                failed = False
                for tc in testcaseelem:
                    tcname = tc.getAttribute("name")
                    tcerror = tc.getElementsByTagName("error")
                    for _ in tcerror:
                        failed_tests.append(tcname)
                        failed = True
                    if not failed:
                        passed_tests.append(tcname)

        if failed_tests:
            failed_tests = self.transform_and_write_to_file(
                failed_tests, "failed_tests.conf", run_params)

        if passed_tests:
            passed_tests = self.transform_and_write_to_file(
                passed_tests, "passed_tests.conf", run_params)
        return passed_tests, failed_tests

    def get_node_text(self, nodes):
        rc = list()
        for node in nodes:
            if node.nodeType == node.TEXT_NODE:
                rc.append(node.data)
        return ''.join(rc)

    # cb-logs-qe mirrors every build's testresult.xml here independent of
    # Jenkins' own build-retention, which is what scripts/rerun_jobs.py's
    # own S3 fallback (get_from_aws) already points at.
    AWS_LINK = 'http://cb-logs-qe.s3-website-us-west-2.amazonaws.com'

    @staticmethod
    def _get_build_version(run_params):
        for param in (run_params or "").split(","):
            if param.startswith("upgrade_version="):
                return param.split("=", 1)[1]
        return None

    def _download_from_s3(self, filepath, run_params):
        build = self._get_build_version(run_params)
        if not build:
            print("Could not determine the build version (no "
                  "upgrade_version in run params) - skipping S3 fallback")
            return None
        job_name = filepath.split('/')[-2]
        job_build_number = filepath.split('/')[-1]
        aws_link = '{0}/{1}/jenkins_logs/{2}/{3}/testresult.xml'.format(
            self.AWS_LINK, build, job_name, job_build_number)
        print("Trying to get the test report from S3: " + aws_link)
        try:
            req = requests.get(aws_link, allow_redirects=True)
            if req.status_code != 200:
                print("Could not get the test report from S3 "
                      "(HTTP %s)" % req.status_code)
                return None
            return req.content
        except Exception as ex:
            print("Error:: " + str(
                ex) + "! Could not reach S3 URL " + aws_link)
            return None

    def parse_testreport_result_xml(self, filepath="", run_params=""):
        if filepath.startswith("http://") or filepath.startswith(
                "https://"):
            # Job URLs always carry a trailing slash (e.g. Jenkins'
            # BUILD_URL); without stripping it here first, this becomes
            # ".../<build>//testReport/..." - a malformed, double-slash
            # path that Jenkins answers with an error page instead of
            # the JUnit-style testReport xml, which then fails to parse.
            filepath = filepath.rstrip("/")
            url_path = filepath + "/testReport/api/xml?pretty=true"
            jobnamebuild = filepath.split('/')
            if not exists('logs'):
                os.mkdir('logs')
            newfilepath = 'logs' + ''.join(os.sep) + '_'.join(
                jobnamebuild[-3:]) + "_testresult.xml"
            print("Downloading " + url_path + " to " + newfilepath)
            content = None
            try:
                req = requests.get(url_path, allow_redirects=True)
                if req.status_code == 200:
                    content = req.content
                else:
                    # The referenced build has commonly just been rotated
                    # out of this (shared, high-churn) executor job's
                    # retention window by the time a rerun looks it up,
                    # which Jenkins answers with a 404 html page rather
                    # than a request exception.
                    print("Could not get the test report from Jenkins "
                          "(HTTP %s) - build may have been rotated/"
                          "deleted" % req.status_code)
            except Exception as ex:
                print("Error:: " + str(
                    ex) + "! Please check if " + url_path + " URL is "
                                                            "accessible!!")
            if content is None:
                content = self._download_from_s3(filepath, run_params)
            if content is None:
                print("Could not get the test report from Jenkins or S3. "
                      "Running all the tests instead for now.")
                return None, None
            filepath = newfilepath
            with open(filepath, 'wb') as fp:
                fp.write(content)
        if filepath == "":
            filepath = "logs/**/*.xml"
        print("Loading result data from " + filepath)
        xml_files = glob(filepath)
        passed_tests = list()
        failed_tests = list()
        for xml_file in xml_files:
            print("-- " + xml_file + " --")
            doc = xml_parse(xml_file)
            testresultelem = doc.getElementsByTagName("testResult")
            testsuitelem = testresultelem[0].getElementsByTagName("suite")
            for ts in testsuitelem:
                testcaseelem = ts.getElementsByTagName("case")
                for tc in testcaseelem:
                    tcname = self.get_node_text(
                        (tc.getElementsByTagName("name")[0]).childNodes)
                    tcstatus = self.get_node_text(
                        (tc.getElementsByTagName("status")[0]).childNodes)
                    if tcstatus == 'PASSED':
                        passed_tests.append(tcname)
                    else:
                        failed_tests.append(tcname)

        if failed_tests:
            failed_tests = self.transform_and_write_to_file(
                failed_tests, "failed_tests.conf", run_params)

        if passed_tests:
            passed_tests = self.transform_and_write_to_file(
                passed_tests, "passed_tests.conf", run_params)

        return passed_tests, failed_tests

    def check_if_exists_with_params(self, test_list, test_line, test_params):
        new_test_line = ''.join(sorted(test_line))
        for t in test_list:
            if test_params:
                t1 = ''.join(sorted(t + "," + test_params.strip()))
            else:
                t1 = ''.join(sorted(t))

            if t1 == new_test_line:
                return True, t
        return False, ""

    def process_include_or_filter_exclude_tests(self, filtertype, option,
                                                tests, options):
        if filtertype == 'include' or filtertype == 'exclude':
            if option.startswith('failed') \
                    or option.startswith('passed') \
                    or option.startswith("http://") \
                    or option.startswith("https://"):
                passfail = option.split("=")
                tests_list = []
                if len(passfail) == 2:
                    if passfail[1].startswith("http://") \
                            or passfail[1].startswith("https://"):
                        tp, tf = self.parse_testreport_result_xml(
                            passfail[1], options.params)
                    else:
                        tp, tf = self.parse_junit_result_xml(
                            passfail[1], options.params)
                elif option.startswith("http://") \
                        or option.startswith("https://"):
                    tp, tf = self.parse_testreport_result_xml(
                        option, options.params)
                    tests_list = tp + tf
                else:
                    tp, tf = self.parse_junit_result_xml(
                        run_params=options.params)
                if tp is None and tf is None:
                    return tests
                if option.startswith('failed') and tf:
                    tests_list = tf
                elif option.startswith('passed') and tp:
                    tests_list = tp
                if filtertype == 'include':
                    tests = tests_list
                else:
                    for line in tests_list:
                        isexisted, t = self.check_if_exists_with_params(
                            tests, line, options.params)
                        if isexisted:
                            tests.remove(t)
            elif option.startswith("file="):
                filterfile = self.locate_conf_file(option.split("=")[1])
                if filtertype == 'include':
                    tests_list = []
                    if filterfile:
                        for line in filterfile:
                            tests_list.append(line.strip())
                    tests = tests_list
                else:
                    for line in filterfile:
                        isexisted, t = self.check_if_exists_with_params(
                            tests, line.strip(), options.params)
                        if isexisted:
                            tests.remove(t)
            else:  # pattern
                if filtertype == 'include':
                    tests = [i for i in tests if re.search(option, i)]
                else:
                    tests = [i for i in tests if not re.search(option, i)]
        else:
            print("Warning: unknown filtertype given (only include/exclude "
                  "supported)!")
        return tests

    @staticmethod
    def launch_sirius_client(taf_path, urls,
                             process_type="standalone_Java_loader"):
        """
        urls is expected to be in the format,
            172.23.10.1:4000;172.23.10.2:4000;...
        and we are interested in getting the intended port_number for this run.
        So the trigger can call the script with format,
            localhost:<port_num>
        """
        port = (urls.split(";")[0]).split(':')[-1]
        if process_type == "standalone_Java_loader":
            SiriusSetup.start_java_loader(taf_path, port=port)
        elif process_type == "standalone_GoLang_loader":
            SiriusSetup.start_golang_loader(taf_path, port=port)
        elif process_type == "docker_Golang_loader":
            SiriusSetup.start_golang_docker(port=port)
        else:
            raise Exception(f"Invalid Sirius process {process_type}")
