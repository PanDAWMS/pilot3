#!/usr/bin/env python
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Authors:
# - Mario Lassnig, mario.lassnig@cern.ch, 2016-17
# - Daniel Drizhuk, d.drizhuk@gmail.com, 2017
# - Tobias Wegner, tobias.wegner@cern.ch, 2017
# - Paul Nilsson, paul.nilsson@cern.ch, 2017-26
# - Wen Guan, wen.guan@cern.ch, 2018

"""Executor module for generic payloads."""

from __future__ import annotations
import logging
import os
import re
import signal
import time
import traceback
from subprocess import PIPE
from typing import Any, TextIO

from pilot.common.errorcodes import ErrorCodes
from pilot.common.pilotcache import get_pilot_cache
from pilot.control.job import send_state
from pilot.info import JobData
from pilot.util.auxiliary import (
    set_pilot_state,  # , show_memory_usage
    list_items
)
from pilot.util.cgroups import (
    move_process_and_descendants_to_cgroup,
    store_oom_baseline
)
from pilot.util.config import config
from pilot.util.container import execute
from pilot.util.constants import (
    UTILITY_AFTER_PAYLOAD_FINISHED,
    UTILITY_AFTER_PAYLOAD_STARTED,
    UTILITY_BEFORE_PAYLOAD,
    UTILITY_WITH_PAYLOAD,
    PILOT_POST_PAYLOAD,
    PILOT_POST_PILOT_SETUP,
    PILOT_POST_SETUP,
    PILOT_PRE_SETUP,
    PILOT_PRE_PAYLOAD,
    UTILITY_AFTER_PAYLOAD_FINISHED2,
    UTILITY_AFTER_PAYLOAD_STARTED2,
)
from pilot.util.filehandling import (
    write_file,
    read_file
)
from pilot.util.https import get_base_urls
from pilot.util.processes import (
    get_kernel_log_mark,
    kill_process,
    kill_processes,
)
from pilot.util.psutils import find_lingering_processes
from pilot.util.timing import (
    add_to_pilot_timing,
    get_time_measurement
)
from pilot.common.exception import PilotException

logger = logging.getLogger(__name__)
errors = ErrorCodes()
pilot_cache = get_pilot_cache()


class InferencePreparationFailure(PilotException):
    """The reserved ATLAS inference file could not be prepared safely."""


class Executor:
    """Executor class for generic payloads."""

    def __init__(self, args: object, job: JobData, out: TextIO, err: TextIO, traces: Any):
        """
        Set initial values.

        Args:
            args: Pilot arguments object.
            job: Job object.
            out: Payload stdout file object.
            err: Payload stderr file object.
            traces: Pilot traces object.
        """
        self.__args = args
        self.__job = job
        self.__out = out  # payload stdout file object
        self.__err = err  # payload stderr file object
        self.__traces = traces
        #        self.__preprocess_stdout_name = ''
        #        self.__preprocess_stderr_name = ''
        self.__coprocess_stdout_name = "coprocess_stdout.txt"
        self.__coprocess_stderr_name = "coprocess_stderr.txt"

    #        self.__postprocess_stdout_name = ''
    #        self.__postprocess_stderr_name = ''

    def get_args(self) -> object:
        """
        Get the pilot arguments object.

        Returns:
            The pilot arguments object.
        """
        return self.__args

    def get_job(self) -> object:
        """
        Get the job object.

        Returns:
            The job object.
        """
        return self.__job

    def pre_setup(self, job: JobData):
        """
        Run pre setup functions.

        Args:
            job: Job object.
        """
        # write time stamps to pilot timing file
        update_time = time.time()
        add_to_pilot_timing(job.jobid, PILOT_PRE_SETUP, update_time, self.__args)

    def post_setup(self, job: JobData, update_time: bool = None):
        """
        Run post run functions.

        Args:
            job: Job object.
            update_time: Explicit time to record; if None the current time is used.
        """
        # write time stamps to pilot timing file
        if not update_time:
            update_time = time.time()
            # pilot-side end of setup, kept since improve_post_setup() later overwrites PILOT_POST_SETUP
            # with the setup end time found in the payload stdout
            add_to_pilot_timing(job.jobid, PILOT_POST_PILOT_SETUP, update_time, self.__args)
        add_to_pilot_timing(job.jobid, PILOT_POST_SETUP, update_time, self.__args)

    def improve_post_setup(self):
        """
        Improve the post setup time if possible.

        More precise timing info can possibly be extracted from payload stdout.
        Read back the currently stored time for the post-setup, then add the elapsed time that passed between that time
        and the time stamp from the payload stdout (if found).
        """
        path = os.path.join(self.__job.workdir, config.Payload.payloadstdout)
        if not os.path.exists(path):
            return

        pilot_user = os.environ.get("PILOT_USER", "generic").lower()
        user = __import__(
            f"pilot.user.{pilot_user}.setup", globals(), locals(), [pilot_user], 0
        )
        try:
            end_setup_time = user.get_end_setup_time(path)  # since epoch
        except Exception as exc:
            logger.debug(f"caught exception: {exc} (will not update setup time)")
            end_setup_time = None
        if end_setup_time:
            # get the currently stored post-setup time
            time_measurement_dictionary = self.__args.timing.get(self.__job.jobid, None)
            current_post_setup = get_time_measurement(
                PILOT_POST_SETUP, time_measurement_dictionary, self.__args.timing
            )
            if current_post_setup:
                logger.info(
                    f"existing post-setup time: {current_post_setup} s (since epoch) (current time: {time.time()})"
                )
                logger.debug(
                    f"extracted end time from payload stdout: {end_setup_time} s"
                )
                diff = end_setup_time - current_post_setup
                logger.info(
                    f"payload setup finished {diff} s later than previously recorded"
                )
                self.post_setup(self.__job, update_time=end_setup_time)

    def utility_before_payload(self, job: JobData) -> str:
        """
        Prepare commands/utilities to run before payload.

        These commands will be executed later (e.g. the payload command setup is
        unknown at this point, which is needed for the preprocessing; preprocessing
        is prepared here).

        Note:
            REFACTOR

        Args:
            job: Job object.

        Returns:
            Utility command string, or empty string if none.
        """
        cmd = ""

        # get the payload command from the user specific code
        pilot_user = os.environ.get("PILOT_USER", "generic").lower()
        user = __import__(
            f"pilot.user.{pilot_user}.common", globals(), locals(), [pilot_user], 0
        )

        # convert the base URLs for trf downloads to a list (most likely from an empty string)
        base_urls = get_base_urls(self.__args.baseurls)

        # should we run any additional commands? (e.g. special monitoring commands)
        cmd_dictionary = user.get_utility_commands(
            order=UTILITY_BEFORE_PAYLOAD, job=job, base_urls=base_urls
        )
        if cmd_dictionary:
            cmd = f"{cmd_dictionary.get('command')} {cmd_dictionary.get('args')}"
            _label = cmd_dictionary.get("label", "utility")
            logger.info(
                f"utility command ('{_label}') to be executed before the payload: {cmd}"
            )

        return cmd

    def utility_with_payload(self, job: JobData) -> str:
        """
        Run functions alongside payload.

        Note:
            REFACTOR

        Args:
            job: Job object.

        Returns:
            Utility command string, or empty string if none.
        """
        cmd = ""

        # get the payload command from the user specific code
        pilot_user = os.environ.get("PILOT_USER", "generic").lower()
        user = __import__(
            f"pilot.user.{pilot_user}.common", globals(), locals(), [pilot_user], 0
        )

        # convert the base URLs for trf downloads to a list (most likely from an empty string)
        base_urls = get_base_urls(self.__args.baseurls)

        # should any additional commands be prepended to the payload execution string?
        cmd_dictionary = user.get_utility_commands(order=UTILITY_WITH_PAYLOAD, job=job, base_urls=base_urls)
        if cmd_dictionary:
            cmd = f"{cmd_dictionary.get('command')} {cmd_dictionary.get('args')}"
            _label = cmd_dictionary.get("label", "utility")
            logger.info(
                f"utility command ('{_label}') to be executed with the payload: {cmd}"
            )

        return cmd

    def get_utility_command(self, order: str = "") -> str:
        """
        Return the command for the requested utility command (downloaded if necessary).

        The utility itself is defined in the user common code according to *order*,
        e.g. ``UTILITY_AFTER_PAYLOAD_STARTED`` means a co-process (see ATLAS user code).

        Args:
            order: Order constant that selects which utility command to return.

        Returns:
            Command string to execute, or empty string if none defined.
        """
        cmd = ""

        # get the payload command from the user specific code
        pilot_user = os.environ.get("PILOT_USER", "generic").lower()
        user = __import__(
            f"pilot.user.{pilot_user}.common", globals(), locals(), [pilot_user], 0
        )

        # convert the base URLs for trf downloads to a list (most likely from an empty string)
        base_urls = get_base_urls(self.__args.baseurls)

        # should any additional commands be executed after the payload?
        cmd_dictionary = user.get_utility_commands(order=order, job=self.__job, base_urls=base_urls)
        if cmd_dictionary:
            cmd = f"{cmd_dictionary.get('command')} {cmd_dictionary.get('args')}"
            _label = cmd_dictionary.get("label", "utility")
            logger.info(
                f"utility command ('{_label}') to be executed after the payload: {cmd}"
            )

        return cmd

    def utility_after_payload_started(self, job: JobData):
        """
        Run utility functions after payload started.

        The payload is already running at this point, so a failure to set up or start the
        utility (e.g. the memory monitor) is logged and does not stop the payload execution
        (PanDA job 7379005140).

        Args:
            job: Job object.
        """
        try:
            self._start_utility_after_payload(job)
        except Exception as error:  # pylint: disable=broad-exception-caught
            logger.error(f"failed to start the utility command after the payload (payload continues without it): {error}",
                         exc_info=True)

    def _start_utility_after_payload(self, job: JobData):
        """Set up and start the utility command to be run after the payload has started.

        Args:
            job: Job object.
        """
        # get the payload command from the user specific code
        pilot_user = os.environ.get("PILOT_USER", "generic").lower()
        user = __import__(
            f"pilot.user.{pilot_user}.common", globals(), locals(), [pilot_user], 0
        )

        # convert the base URLs for trf downloads to a list (most likely from an empty string)
        base_urls = get_base_urls(self.__args.baseurls)

        # should any additional commands be executed after the payload?
        cmd_dictionary = user.get_utility_commands(
            order=UTILITY_AFTER_PAYLOAD_STARTED, job=job, base_urls=base_urls
        )
        if cmd_dictionary:
            cmd = f"{cmd_dictionary.get('command')} {cmd_dictionary.get('args')}"
            logger.info(f"utility command to be executed after the payload: {cmd}")

            # how should this command be executed?
            utilitycommand = user.get_utility_command_setup(
                cmd_dictionary.get("command"), job
            )
            if not utilitycommand:
                logger.warning("empty utility command - nothing to run")
                return
            try:
                proc1 = execute(
                    utilitycommand,
                    workdir=job.workdir,
                    returnproc=True,
                    usecontainer=False,
                    stdout=PIPE,
                    stderr=PIPE,
                    cwd=job.workdir,
                    job=job,
                )
            except Exception as error:
                logger.error(f"could not execute: {error}")
            else:
                # store process handle in job object, and keep track on how many times the command has been launched
                # also store the full command in case it needs to be restarted later (by the job_monitor() thread)
                logger.debug(f"storing process for {utilitycommand}")
                job.utilities[cmd_dictionary.get("command")] = [
                    proc1,
                    1,
                    utilitycommand,
                ]

                # wait for command to start
                # time.sleep(1)
                # cmd = utilitycommand.split(';')[-1]
                # prmon = f'prmon --pid {job.pid}'
                # pid = None
                # if prmon in cmd:
                #    import subprocess
                #    import re
                #    ps = subprocess.run(['ps', 'aux', str(os.getpid())], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                #                       encoding='utf-8')
                #    pattern = r'\b\d+\b'
                #    for line in ps.stdout.split('\n'):
                #        if prmon in line and f';{prmon}' not in line:  # ignore the line that includes the setup
                #            matches = re.findall(pattern, line)
                #            if matches:
                #                pid = matches[0]
                #                break
                # if pid:
                #    logger.info(f'{prmon} command has pid={pid} (appending to cmd dictionary)')
                #    job.utilities[cmd_dictionary.get('command')].append(pid)
                # else:
                #    logger.info(f'could not extract any pid from ps for cmd={cmd}')

    def utility_after_payload_finished(self, job: JobData, order: str) -> (str, str, bool):
        """
        Prepare commands/utilities to run after payload has finished.

        The order constant selects which utility to run; valid values are
        ``UTILITY_AFTER_PAYLOAD_FINISHED`` and ``UTILITY_AFTER_PAYLOAD_FINISHED2``.

        Args:
            job: Job object.
            order: String constant used for utility selection.

        Returns:
            A 3-tuple ``(command, label, ignore_failure)`` where *command* is the
            full command string, *label* is its display name, and *ignore_failure*
            indicates whether a non-zero exit code should be suppressed.
        """
        cmd = ""

        # get the payload command from the user specific code
        pilot_user = os.environ.get("PILOT_USER", "generic").lower()
        user = __import__(
            f"pilot.user.{pilot_user}.common", globals(), locals(), [pilot_user], 0
        )

        # convert the base URLs for trf downloads to a list (most likely from an empty string)
        base_urls = get_base_urls(self.__args.baseurls)

        # should any additional commands be prepended to the payload execution string?
        cmd_dictionary = user.get_utility_commands(order=order, job=job, base_urls=base_urls)
        label = cmd_dictionary.get("label") if cmd_dictionary else "unknown"
        if cmd_dictionary:
            cmd = f"{cmd_dictionary.get('command')} {cmd_dictionary.get('args')}"
            logger.info(
                f"utility command ('{label}') to be executed after the payload has finished: {cmd}"
            )

        ignore_failure = (
            cmd_dictionary.get("ignore_failure") if cmd_dictionary else False
        )
        return cmd, label, ignore_failure

    def execute_utility_command(self, cmd: str, job: JobData, label: str) -> int:
        """
        Execute a utility command (e.g. pre/postprocess commands).

        Args:
            cmd: Full command string to execute.
            job: Job object.
            label: Command label (e.g. ``'preprocess'``, ``'postprocess'``).

        Returns:
            Exit code returned by the command.
        """
        exit_code, stdout, stderr = execute(
            cmd, workdir=job.workdir, cwd=job.workdir, usecontainer=False
        )
        if exit_code:
            ignored_exit_codes = [160, 161, 162]
            logger.warning(
                f"command returned non-zero exit code: {cmd} (exit code = {exit_code}) - see utility logs for details"
            )
            if label == "preprocess":
                err = errors.PREPROCESSFAILURE
            elif label == "postprocess":
                err = errors.POSTPROCESSFAILURE
            else:
                err = 0  # ie ignore
                exit_code = 0
            if (
                err and exit_code not in ignored_exit_codes
            ):  # ignore no-more-data-points exit codes
                job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(err)
            if exit_code in ignored_exit_codes:
                job.transexitcode = exit_code

        # write output to log files
        self.write_utility_output(job.workdir, label, stdout, stderr)

        return exit_code

    def write_utility_output(self, workdir: str, step: str, stdout: str, stderr: str):
        """
        Write utility command stdout and stderr to files in the job workdir.

        Output files are named ``<step>_stdout.txt`` and ``<step>_stderr.txt``
        (e.g. ``preprocess_stdout.txt``).

        Args:
            workdir: Job working directory.
            step: Utility step name (e.g. ``'preprocess'``, ``'postprocess'``).
            stdout: Captured stdout from the utility command.
            stderr: Captured stderr from the utility command.
        """
        # dump to file
        try:
            # name_stdout = step + '_stdout.txt'
            # name_stderr = step + '_stderr.txt'
            # if step == 'preprocess':
            #    self.__preprocess_stdout_name = name_stdout
            #    self.__preprocess_stderr_name = name_stderr
            # elif step == 'postprocess':
            #    self.__postprocess_stdout_name = name_stdout
            #    self.__postprocess_stderr_name = name_stderr
            name = os.path.join(workdir, step + "_stdout.txt")
            write_file(name, stdout, unique=True)
        except PilotException as error:
            logger.warning(f"failed to write utility stdout to file: {error}, {stdout}")
        else:
            logger.debug(f"wrote {name}")

        try:
            name = os.path.join(workdir, step + "_stderr.txt")
            write_file(name, stderr, unique=True)
        except PilotException as error:
            logger.warning(f"failed to write utility stderr to file: {error}, {stderr}")
        else:
            logger.debug(f"wrote {name}")

    def pre_payload(self, job: JobData):
        """
        Run functions before payload execution.

        Writes a pre-payload timestamp to the pilot timing file.

        Args:
            job: Job object.
        """
        # write time stamps to pilot timing file
        update_time = time.time()
        add_to_pilot_timing(job.jobid, PILOT_PRE_PAYLOAD, update_time, self.__args)

        # where the kernel log stands as the payload starts, so that the dmesg memory scan
        # counts only the OOM kills logged while this payload ran
        pilot_cache.kernel_log_marks[job.jobid] = get_kernel_log_mark()

    def post_payload(self, job: JobData):
        """
        Run functions after payload execution.

        Writes a post-payload timestamp to the pilot timing file.

        Args:
            job: Job object.
        """
        # write time stamps to pilot timing file
        update_time = time.time()
        add_to_pilot_timing(job.jobid, PILOT_POST_PAYLOAD, update_time, self.__args)

    def run_command(self, cmd: str, label: str = "") -> Any:
        """
        Execute the given command and return the process handle.

        Args:
            cmd: Command string to execute.
            label: Optional label used for log messages and stdout/stderr file naming.

        Returns:
            The :class:`subprocess.Popen` object on success, or ``None`` on failure.
        """
        if label:
            logger.info(f"\n\n{label}:\n\n{cmd}\n")
        if label == "coprocess":
            try:
                out = open(
                    os.path.join(self.__job.workdir, self.__coprocess_stdout_name), "wb"
                )
                err = open(
                    os.path.join(self.__job.workdir, self.__coprocess_stderr_name), "wb"
                )
            except IOError as error:
                logger.warning(f"failed to open coprocess stdout/err: {error}")
                out = None
                err = None
        else:
            out = None
            err = None
        try:
            proc = execute(
                cmd,
                workdir=self.__job.workdir,
                returnproc=True,
                stdout=out,
                stderr=err,
                usecontainer=False,
                cwd=self.__job.workdir,
                job=self.__job,
            )
        except Exception as error:
            logger.error(f"could not execute: {error}")
            return None
        if isinstance(proc, tuple) and not proc[0]:
            logger.error("failed to execute command")
            return None

        logger.info(f"started {label} -- pid={proc.pid} executable={cmd}")

        return proc

    @staticmethod
    def prepare_payload_inference(job: JobData) -> bool:
        """Prepare ATLAS inference configuration immediately before payload launch."""
        if os.environ.get("PILOT_USER", "generic").lower() != "atlas":
            return False
        from pilot.user.atlas.inference import InferenceConfigurationError, prepare_job_inference

        try:
            return prepare_job_inference(job)
        except InferenceConfigurationError as exc:
            raise InferencePreparationFailure(str(exc), code=errors.PAYLOADEXECUTIONFAILURE) from exc
        except OSError as exc:
            raise InferencePreparationFailure("could not safely prepare inference_service.json in payload workdir",
                                              code=errors.PAYLOADEXECUTIONFAILURE) from exc

    def run_payload(self, job: JobData, cmd: str, out: Any, err: Any) -> Any:
        """
        Set up and execute the main payload process.

        Note:
            REFACTOR using run_command()

        Args:
            job: Job object.
            cmd: Payload command string.
            out: Stdout file object (deprecated; currently unused).
            err: Stderr file object (deprecated; currently unused).

        Returns:
            The :class:`subprocess.Popen` object for the running payload, or
            ``None`` if the process could not be started.
        """
        # main payload process steps

        # add time for PILOT_PRE_PAYLOAD
        self.pre_payload(job)
        inference_prepared = self.prepare_payload_inference(job)

        logger.info(f"\n\npayload execution command:\n\n{cmd}\n")
        try:
            proc = execute(
                cmd,
                workdir=job.workdir,
                returnproc=True,
                usecontainer=True,
                stdout=out,
                stderr=err,
                cwd=job.workdir,
                job=job,
                inference_file_prepared=inference_prepared,
            )
        except Exception as error:
            logger.error(f"could not execute: {error}")
            return None
        if isinstance(proc, tuple) and not proc[0]:
            logger.error("failed to execute payload")
            return None

        logger.info(f"started -- pid={proc.pid} executable={cmd}")
        job.pid = proc.pid
        job.pgrp = os.getpgid(job.pid)
        set_pilot_state(job=job, state="running")

        # move the payload process to the cgroup if cgroups are used
        try:
            if pilot_cache.use_cgroups:
                cgroup_path = pilot_cache.get_cgroup("subprocesses")
                if cgroup_path:
                    logger.info(
                        f"moving process (pid={job.pid}) to cgroup: {cgroup_path}"
                    )
                    _ = move_process_and_descendants_to_cgroup(cgroup_path, job.pid)

                    # snapshot the cumulative memory.events OOM counters so that the
                    # post-payload check can work on deltas belonging to this payload
                    # only (the subprocesses cgroup is shared for the pilot lifetime)
                    _ = store_oom_baseline(cgroup_path)
                else:
                    logger.warning("cannot move process to cgroup - no cgroup path found")
        except Exception as e:
            logger.warning(f"failed to move process to cgroup: {e}")

        # _cmd = self.utility_with_payload(job)
        self.utility_after_payload_started(job)

        return proc

    def extract_setup(self, cmd: str) -> str:
        """
        Extract the setup portion from the full payload command.

        The extracted setup string is prepended to pre/postprocess commands so
        they run in the same software environment as the main payload.

        Args:
            cmd: Full payload command string.

        Returns:
            The setup prefix extracted from *cmd*.
        """

        def cut_str_from(_cmd: str, _str: str) -> str:
            """Cut the string from the position of the given _cmd."""
            return _cmd[: _cmd.find(_str)]

        def cut_str_from_last_semicolon(_cmd: str) -> str:
            """
            Cut the string from the last semicolon.

            NOTE: this will not work if jobParams also contain ;
            """
            # remove any trailing spaces and ;-signs
            _cmd = _cmd.strip()
            _cmd = _cmd[:-1] if _cmd.endswith(";") else _cmd
            last_bit = _cmd.split(";")[-1]
            return _cmd.replace(last_bit.strip(), "")

        if (
            "/" in self.__job.transformation
        ):  # e.g. http://pandaserver.cern.ch:25080/trf/user/runHPO-00-00-01
            trfname = self.__job.transformation[
                self.__job.transformation.rfind("/") + 1:
            ]  # runHPO-00-00-01
            _trf = "./" + trfname
        else:
            trfname = self.__job.transformation
            _trf = "./" + self.__job.transformation

        if _trf in cmd:
            setup = cut_str_from(cmd, _trf)
        elif trfname in cmd:
            setup = cut_str_from(cmd, trfname)
        else:
            setup = cut_str_from_last_semicolon(cmd)

        return setup

    def wait_graceful(self, args: object, proc: Any) -> int:
        """
        Wait for the payload process to finish, respecting graceful stop requests.

        Polls *proc* every second. If ``args.graceful_stop`` is set, sends
        SIGTERM followed by SIGKILL after a 10-second grace period.

        Args:
            args: Pilot arguments object (must expose a ``graceful_stop`` event).
            proc: Running payload subprocess object.

        Returns:
            Exit code of the payload process, or ``None`` if it was not collected.
        """
        breaker = False
        exit_code = None
        iteration = 0
        while True:
            time.sleep(0.1)

            iteration += 1
            for _ in range(60):
                if args.graceful_stop.is_set():
                    breaker = True
                    logger.info(f"breaking -- sending SIGTERM to pid={proc.pid}")
                    os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                    break
                exit_code = proc.poll()
                if exit_code is not None:
                    break
                time.sleep(1)
            if breaker:
                logger.info(
                    f"breaking -- sleep 10 s before sending SIGKILL pid={proc.pid}"
                )
                time.sleep(10)
                proc.kill()
                break

            exit_code = proc.poll()

            if iteration % 10 == 0:
                logger.info(
                    f"running: iteration={iteration} pid={proc.pid} exit_code={exit_code}"
                )
            if exit_code is not None:
                break
            continue

        return exit_code

    def get_payload_command(self) -> str:
        """
        Return the payload command string.

        Delegates to the user plugin's ``get_payload_command()``. Sets pilot
        error codes and traces error on failure.

        Returns:
            The payload command string, or an empty string on failure.
        """
        cmd = ""
        # for testing looping job: cmd = user.get_payload_command(job) + ';sleep 240'
        try:
            pilot_user = os.environ.get("PILOT_USER", "generic").lower()
            user = __import__(
                f"pilot.user.{pilot_user}.common", globals(), locals(), [pilot_user], 0
            )
            cmd = user.get_payload_command(self.__job, args=self.__args)  # + 'sleep 900'  # to test looping jobs
        except PilotException as error:
            self.post_setup(self.__job)
            logger.error(traceback.format_exc())
            self.__job.piloterrorcodes, self.__job.piloterrordiags = errors.add_error_code(
                error.get_error_code()
            )
            # check for exceptions to ignore (otherwise the pilot itself will be marked as failed)
            if "Remote file open timed out" in traceback.format_exc():
                logger.info("non-fatal error - will not set traces error code")
            else:
                self.__traces.pilot["error_code"] = self.__job.piloterrorcodes[0]
            logger.fatal(
                f"could not define payload command (traces error set to: {self.__traces.pilot['error_code']})"
            )

        return cmd

    def run_preprocess(self, job: JobData):
        """
        Run any preprocess payloads.

        Args:
            job: Job object.

        Returns:
            Exit code from the preprocess command (0 on success).

        Raises:
            Exception: Re-raised if ``utility_before_payload()`` raises.
        """
        exit_code = 0

        try:
            # note: this might update the jobparams
            cmd_before_payload = self.utility_before_payload(job)
        except Exception as error:
            logger.error(error)
            raise error

        if cmd_before_payload:
            cmd_before_payload = job.setup + cmd_before_payload
            logger.info(f"\n\npreprocess execution command:\n\n{cmd_before_payload}\n")
            exit_code = self.execute_utility_command(
                cmd_before_payload, job, "preprocess"
            )
            if exit_code == 160:
                logger.warning("no more HP points - time to abort processing loop")
            elif exit_code == 161:
                logger.warning(
                    "no more HP points but at least one point was processed - time to abort processing loop"
                )
            elif exit_code == 162:
                logger.warning(
                    "loop count reached the limit - time to abort processing loop"
                )
            elif exit_code:
                # set error code
                job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(
                    errors.PREPROCESSFAILURE
                )
                logger.fatal(
                    f"cannot continue since preprocess failed: exit_code={exit_code}"
                )
            else:
                # in case the preprocess produced a command, chmod it
                path = os.path.join(
                    job.workdir,
                    job.containeroptions.get("containerExec", "does_not_exist"),
                )
                if os.path.exists(path):
                    os.chmod(path, 0o755)

        return exit_code

    def should_verify_setup(self) -> bool:
        """
        Determine if the setup command should be verified before the payload runs.

        Returns:
            True if the setup should be verified, False otherwise.
        """
        pilot_user = os.environ.get("PILOT_USER", "generic").lower()
        user = __import__(
            f"pilot.user.{pilot_user}.setup", globals(), locals(), [pilot_user], 0
        )

        return user.should_verify_setup(self.__job)

    @staticmethod
    def resolve_payload_exit_code(exit_code: int, stdout: str, stderr: str) -> int:
        """Resolve the final payload process exit code.

        ``exit_code`` here is the raw OS-level exit status of the whole
        apptainer-wrapped payload process (from ``wait_graceful()`` /
        ``proc.poll()``), not the transform's own internal result. ALRB
        separately probes the apptainer binary at job start with
        ``apptainer buildcfg ...``, a *different* subcommand from the one
        that actually launches the payload container. On some apptainer
        builds that unrelated probe is rejected ("unknown shorthand flag" /
        "unknown flag:"), and that failure can leak through as a non-zero
        exit code for the whole wrapped process - even though the transform
        itself completed successfully. ATLAS transforms (Gen_tf.py etc.)
        always report their own definitive result via a
        "... stopped at ..., trf exit code N" trailer in stdout. If that
        trailer reports 0 while the wrapper's own exit code is non-zero, and
        the only issue found in stderr is this known-benign buildcfg probe
        (i.e. no other apptainer/singularity pattern takes precedence), the
        transform's own report is trusted instead of the wrapper's exit code.

        Args:
            exit_code: raw exit code of the wrapped payload process.
            stdout: full payload stdout.
            stderr: full payload stderr.

        Returns:
            int: the (possibly corrected) exit code.
        """
        if exit_code <= 0 or not stdout:
            # nothing to correct: already success, or a signal/negative code
            # (killed process) that should not be second-guessed from stdout
            return exit_code

        _, error_message = errors.resolve_transform_error(exit_code, stderr)
        if error_message not in ("unknown shorthand flag", "unknown flag:"):
            return exit_code

        matches = re.findall(r"trf exit code (-?\d+)", stdout)
        if matches and int(matches[-1]) == 0:
            logger.warning(
                f"wrapper reported exit_code={exit_code} but the transform's own "
                "trailer reports 'trf exit code 0', and the only stderr issue is "
                "the known-benign apptainer buildcfg probe - trusting the "
                "transform's own result"
            )
            return 0

        return exit_code

    @staticmethod
    def collect_setup_diagnostics(stdout: str, stderr: str, stdout_filename: str,
                                  stderr_filename: str) -> tuple[str, str, str]:
        """Collect all available output from a failed setup verification.

        ``execute()`` returns whatever it captured in memory, which for a
        timed-out command is an empty stdout plus the reason for the kill in
        stderr, while the child process writes its own output to
        ``setup.stdout``/``setup.stderr``. Either source can be empty, so each
        stream is only read back from file when it is missing from memory:
        reading both unconditionally overwrote the in-memory stderr - the only
        description of the failure - with an empty file (the container writes
        everything to stdout, leaving setup.stderr empty).

        Args:
            stdout: stdout as returned by ``execute()`` (may be empty).
            stderr: stderr as returned by ``execute()`` (may be empty).
            stdout_filename: path to the setup stdout file.
            stderr_filename: path to the setup stderr file.

        Returns:
            tuple[str, str, str]: (stdout, stderr, diagnostics), where
            *diagnostics* is stderr followed by stdout, or a placeholder when
            no output at all could be found.
        """
        if not stdout and os.path.exists(stdout_filename):
            stdout = read_file(stdout_filename)
        if not stderr and os.path.exists(stderr_filename):
            stderr = read_file(stderr_filename)

        diagnostics = stderr + stdout
        if not diagnostics:
            # note: this text must not match any pattern in
            # ErrorCodes.resolve_transform_error(), or the pilot will end up
            # pattern-matching its own placeholder
            diagnostics = "setup verification failed without any output (check setup logs)"

        return stdout, stderr, diagnostics

    @staticmethod
    def resolve_setup_verification_result(exit_code: int, stdout: str, diagnostics: str,
                                          stderr: str = "") -> tuple[int, str]:
        """Resolve the final exit code/diagnostics for a setup verification run.

        A ``COMMANDTIMEDOUT`` exit code means ``execute()`` had to kill the
        command because it never finished (e.g. a container startup stalling
        on CVMFS). Nothing was produced to pattern-match in that case, so the
        time-out is reported as such (``SETUPTIMEDOUT``) rather than being run
        through the apptainer/singularity stderr patterns.

        The setup verification command (see ``run()``) always appends
        ``echo "Done."`` as its final statement. ALRB separately probes the
        apptainer binary at job start with ``apptainer buildcfg ...``, a
        *different* subcommand from the one that actually runs this
        verification container. On some apptainer builds that unrelated
        probe is rejected ("unknown shorthand flag" / "unknown flag:"), and
        that failure can leak through as a non-zero exit code for the whole
        wrapper - even though the setup script itself ran to completion
        inside the container. If the "Done." marker reached stdout, the
        container definitely started and the shell ran to the end, so that
        reclassified error is noise from the unrelated probe, not a real
        setup failure, and must not fail the job.

        Args:
            exit_code: raw exit code from the setup verification command.
            stdout: captured stdout from the setup verification command.
            diagnostics: combined diagnostic text (typically stderr + stdout).
            stderr: captured stderr, used on its own for the time-out
                diagnostics since it holds the reason the command was killed.

        Returns:
            tuple[int, str]: (exit_code, diagnostics), overridden to (0, "")
            when the failure is determined to be the benign buildcfg-probe
            artifact; otherwise the (possibly reclassified) exit code and
            formatted diagnostics.
        """
        if exit_code == errors.COMMANDTIMEDOUT:
            logger.warning("the setup verification command was timed out - reporting it as a setup time-out")
            # keep the diagnostics short: format_diagnostics() truncates to 256
            # characters and the setup command string alone is longer than that,
            # which would push the actual time-out out of the reported message
            found = re.search(r"timed out after ([\d.]+) seconds", stderr or diagnostics)
            reason = (
                f"the containerised setup command did not finish within {round(float(found.group(1)))} s "
                f"and was killed"
                if found
                else "the containerised setup command did not finish and was killed"
            )
            return errors.SETUPTIMEDOUT, errors.format_diagnostics(errors.SETUPTIMEDOUT, reason)

        _exit_code, error_message = errors.resolve_transform_error(exit_code, diagnostics)
        if error_message:
            logger.warning(f"found apptainer error in stderr: {error_message}")

        done_marker_seen = bool(stdout) and any(line.strip() == "Done." for line in stdout.splitlines())
        if error_message in ("unknown shorthand flag", "unknown flag:") and done_marker_seen:
            logger.warning(
                "ignoring apptainer buildcfg probe error in setup verification - "
                "the setup script reached its final 'Done.' marker, so the "
                "container and setup actually completed successfully"
            )
            return 0, ""

        if _exit_code != exit_code:
            logger.warning(f"reclassified setup exit code {exit_code} -> {_exit_code}")
        return _exit_code, errors.format_diagnostics(_exit_code, diagnostics)

    def run(self) -> tuple[int, str]:  # noqa: C901
        """
        Run all payload processes including pre/post-processes and utilities.

        For HPO jobs the loop continues until the preprocess returns a special
        exit code (160–162).

        Returns:
            A 2-tuple ``(exit_code, diagnostics)`` where *exit_code* is the final
            payload exit code and *diagnostics* is a human-readable error string
            (empty on success).
        """
        diagnostics = ""

        # get the payload command from the user specific code
        self.pre_setup(self.__job)

        # get the user defined payload command
        cmd = self.get_payload_command()
        if not cmd:
            logger.warning("aborting run() since payload command could not be defined")
            return errors.UNKNOWNPAYLOADFAILURE, "undefined payload command"

        # extract the setup in case the preprocess command needs it
        self.__job.setup = self.extract_setup(cmd)
        # should the setup be verified? (user defined)
        verify_setup = self.should_verify_setup()
        if verify_setup:
            logger.info(f"extracted setup to be verified:\n\n{self.__job.setup}")
            logger.warning('setup verification will lead to some repeated messages next, before the payload is executed')
            try:
                _cmd = self.__job.setup
                stdout_filename = os.path.join(self.__job.workdir, "setup.stdout")
                stderr_filename = os.path.join(self.__job.workdir, "setup.stderr")
                out = open(stdout_filename, "wb")
                err = open(stderr_filename, "wb")
                # remove any trailing spaces and ;-signs
                _cmd = _cmd.strip()
                trail = ";" if not _cmd.endswith(";") else ""
                _cmd += trail + 'echo "Done."'
                # Cap the setup verification at 10 minutes.  Without an explicit
                # timeout execute() defaults to 10 days, so a hung apptainer
                # container startup (e.g. CVMFS stall) freezes the pilot permanently.
                _setup_verify_timeout = 10 * 60
                exit_code, stdout, stderr = execute(
                    _cmd,
                    workdir=self.__job.workdir,
                    returnproc=False,
                    usecontainer=True,
                    stdout=out,
                    stderr=err,
                    cwd=self.__job.workdir,
                    job=self.__job,
                    timeout=_setup_verify_timeout,
                )
                # the command has finished (or been killed), so close the output
                # files before they are read back - and before any early return
                # below, which used to leak both file objects
                if out:
                    out.close()
                    logger.debug(f"closed {stdout_filename}")
                if err:
                    err.close()
                    logger.debug(f"closed {stderr_filename}")
                if exit_code:
                    logger.warning(f"setup returned exit code={exit_code}")
                    stdout, stderr, diagnostics = self.collect_setup_diagnostics(
                        stdout, stderr, stdout_filename, stderr_filename
                    )
                    exit_code, diagnostics = self.resolve_setup_verification_result(
                        exit_code, stdout, diagnostics, stderr=stderr
                    )
                    if exit_code:
                        return exit_code, diagnostics
            except Exception as error:
                diagnostics = f"could not execute: {error}"
                logger.error(diagnostics)
                return errors.PAYLOADEXECUTIONEXCEPTION, diagnostics

        self.post_setup(self.__job)

        # a loop is needed for HPO jobs
        # abort when nothing more to run, or when the preprocess returns a special exit code
        iteration = 0
        while True:
            logger.info(f"payload iteration loop #{iteration + 1}")
            os.environ["PILOT_EXEC_ITERATION_COUNT"] = f"{iteration}"
            # if self.__args.debug:
            #    show_memory_usage()

            # first run the preprocess (if necessary) - note: this might update jobparams -> must update cmd
            jobparams_pre = self.__job.jobparams
            exit_code = self.run_preprocess(self.__job)
            jobparams_post = self.__job.jobparams
            if exit_code:
                if 160 <= exit_code <= 162:
                    exit_code = 0
                    # wipe the output file list since there won't be any new files
                    # any output files from previous iterations, should have been transferred already
                    logger.debug(
                        "reset outdata since further output should not be expected after preprocess exit"
                    )
                    self.__job.outdata = []
                break
            if jobparams_pre != jobparams_post:
                logger.debug("jobparams were updated by utility_before_payload()")
                # must update cmd
                cmd = cmd.replace(jobparams_pre, jobparams_post)

            # now run the main payload, when it finishes, run the postprocess (if necessary)
            # note: no need to run any main payload in HPO Horovod jobs on Kubernetes
            if os.environ.get("HARVESTER_HOROVOD", "") == "":
                try:
                    proc = self.run_payload(self.__job, cmd, self.__out, self.__err)
                except InferencePreparationFailure as error:
                    return error.get_error_code(), str(error)
                if not proc:
                    # something went wrong, abort
                    exit_code = errors.UNKNOWNEXCEPTION
                    diagnostics = "command execution failed, check log for clues"
                    break
            else:
                proc = None

            proc_co = None
            if proc is None:
                # run the post-process command even if there was no main payload
                if os.environ.get("HARVESTER_HOROVOD", "") != "":
                    logger.info("no need to execute any main payload")
                    exit_code = self.run_utility_after_payload_finished(
                        exit_code, True, UTILITY_AFTER_PAYLOAD_FINISHED2
                    )
                    self.post_payload(self.__job)
                else:
                    break
            else:
                # the process is now running, update the server
                # test 'tobekilled' from here to try payload kill
                send_state(self.__job, self.__args, self.__job.state)

                # note: when sending a state change to the server, the server might respond with 'tobekilled'
                if self.__job.state == "failed":
                    logger.warning("job state is 'failed' - abort payload and run()")
                    kill_processes(proc.pid)
                    break

                # allow for a secondary command to be started after the payload (e.g. a coprocess)
                utility_cmd = self.get_utility_command(
                    order=UTILITY_AFTER_PAYLOAD_STARTED2,
                )
                if utility_cmd:
                    logger.debug(f"starting utility command: {utility_cmd}")
                    label = "coprocess" if "coprocess" in utility_cmd else None
                    proc_co = self.run_command(utility_cmd, label=label)

                logger.info("will wait for graceful exit")
                exit_code = self.wait_graceful(self.__args, proc)
                if exit_code:
                    stdout_content = read_file(os.path.join(self.__job.workdir, config.Payload.payloadstdout))
                    stderr_content = read_file(os.path.join(self.__job.workdir, config.Payload.payloadstderr))
                    exit_code = self.resolve_payload_exit_code(exit_code, stdout_content, stderr_content)
                # reset error if Raythena decided to kill payload (no error)
                if errors.KILLPAYLOAD in self.__job.piloterrorcodes:
                    logger.debug("ignoring KILLPAYLOAD error")
                    (
                        self.__job.piloterrorcodes,
                        self.__job.piloterrordiags,
                    ) = errors.remove_error_code(
                        errors.KILLPAYLOAD,
                        pilot_error_codes=self.__job.piloterrorcodes,
                        pilot_error_diags=self.__job.piloterrordiags,
                    )
                    exit_code = 0
                    state = "finished"
                else:
                    state = "finished" if exit_code == 0 else "failed"
                set_pilot_state(job=self.__job, state=state)
                logger.info(
                    f"\n\nfinished pid={proc.pid} exit_code={exit_code} state={self.__job.state}\n"
                )

                # stop the utility command (e.g. a coprocess if necessary
                if proc_co:
                    logger.debug(f"stopping utility command: {utility_cmd}")
                    kill_processes(proc_co.pid)

                if exit_code is None:
                    logger.warning(
                        "detected unset exit_code from wait_graceful - reset to -1"
                    )
                    exit_code = -1

                for order in (
                    UTILITY_AFTER_PAYLOAD_FINISHED,
                    UTILITY_AFTER_PAYLOAD_FINISHED2,
                ):
                    exit_code = self.run_utility_after_payload_finished(
                        exit_code, state, order
                    )

                # keep track of post-payload timing
                self.post_payload(self.__job)

                # improve the post-setup timing if possible (more precise time info regarding setup can possibly be
                # extracted from the payload stdout)
                self.improve_post_setup()

                # stop any running utilities
                if self.__job.utilities != {}:
                    self.stop_utilities()

                # make sure there are no lingering processes
                items = find_lingering_processes(os.getpid())
                if items:
                    logger.warning("found lingering processes - will now be removed")
                    list_items(items)
                    for item in items:
                        kill_process(item, hardkillonly=True)
                else:
                    logger.info("found no lingering processes")

            if self.__job.is_hpo and state != "failed":
                # in case there are more hyper-parameter points, move away the previous log files
                # self.rename_log_files(iteration)
                iteration += 1
            else:
                break

        return exit_code, diagnostics

    def run_utility_after_payload_finished(
        self, exit_code: int, state: str, order: str
    ) -> int:
        """
        Run a utility command after the main payload has finished.

        In Horovod mode the corresponding post-process is selected; otherwise a
        different post-process (e.g. Xcache) may be selected. The *order* constant
        must be one of ``UTILITY_AFTER_PAYLOAD_FINISHED`` or
        ``UTILITY_AFTER_PAYLOAD_FINISHED2``.

        Args:
            exit_code: Transform exit code from the main payload.
            state: Payload completion state; ``'finished'`` or ``'failed'``.
            order: Constant used to select which utility command to run.

        Returns:
            Possibly updated exit code (non-zero only if the utility failed and
            *exit_code* was previously zero and ``ignore_failure`` is False).
        """
        _exit_code = 0
        try:
            (
                cmd_after_payload,
                label,
                ignore_failure,
            ) = self.utility_after_payload_finished(self.__job, order)
        except Exception as error:
            logger.error(error)
            ignore_failure = False
        else:
            if cmd_after_payload and self.__job.postprocess and state != "failed":
                cmd_after_payload = self.__job.setup + cmd_after_payload
                logger.info(
                    f"\n\npostprocess execution command:\n\n{cmd_after_payload}\n"
                )
                _exit_code = self.execute_utility_command(
                    cmd_after_payload, self.__job, label
                )
            elif cmd_after_payload:
                logger.info(
                    f"\n\npostprocess execution command:\n\n{cmd_after_payload}\n"
                )
                _exit_code = self.execute_utility_command(
                    cmd_after_payload, self.__job, label
                )

        # only set a new non-zero exit code if exit_code was not already set and ignore_failure is False
        # (e.g. any Xcache failure should be ignored to prevent job from failing since exit_code might get updated)
        if _exit_code and not exit_code and not ignore_failure:
            exit_code = _exit_code

        return exit_code

    def stop_utilities(self):
        """Stop any running utilities."""
        pilot_user = os.environ.get("PILOT_USER", "generic").lower()
        user = __import__(
            f"pilot.user.{pilot_user}.common", globals(), locals(), [pilot_user], 0
        )

        for utcmd in list(self.__job.utilities.keys()):
            utproc = self.__job.utilities[utcmd][0]
            if utproc:
                # get the pid for prmon
                _list = self.__job.utilities.get("MemoryMonitor")
                if _list:
                    pid = int(_list[-1]) if len(_list) == 4 else utproc.pid
                    logger.info(f"using pid={pid} to kill prmon")
                else:
                    logger.warning(
                        f"did not find the pid for the memory monitor in the utilities list: {self.__job.utilities}"
                    )
                    pid = utproc.pid
                status = self.kill_and_wait_for_process(pid, user, utcmd)
                logger.info(
                    f"utility process {utproc.pid} cleanup finished with status={status}"
                )
                user.post_utility_command_action(utcmd, self.__job)

    def kill_and_wait_for_process(self, pid: int, user: str, utcmd: str) -> int:
        """
        Kill a utility process and wait for it to finish.

        Sends the signal returned by ``user.get_utility_command_kill_signal()``
        to *pid*, then waits for it to exit.

        Args:
            pid: Process ID of the utility to kill.
            user: Pilot user/experiment plugin module.
            utcmd: Utility command name (used to look up the kill signal).

        Returns:
            The process exit status on normal exit, ``True`` if the process had
            already ended, or ``None`` on abnormal termination or OS error.
        """
        sig = user.get_utility_command_kill_signal(utcmd)
        logger.info(f"stopping utility process '{utcmd}' with signal {sig}")

        try:
            # Send SIGUSR1 signal to the process
            os.kill(pid, sig)

            # Check if the process exists
            if os.kill(pid, 0):
                # Wait for the process to finish
                _, status = os.waitpid(pid, 0)

                # Check the exit status of the process
                if os.WIFEXITED(status):
                    logger.debug("normal exit")
                    return os.WEXITSTATUS(status)

                # Handle abnormal termination if needed
                logger.warning("abnormal termination")
                return None

            # Process doesn't exist - ignore
            logger.info(f"process {pid} no longer exists")
            return True

        except OSError as exc:
            # Handle errors, such as process not found
            logger.warning(f"Error sending signal to/waiting for process {pid}: {exc}")
            return None

#        try:
#            # Send SIGUSR1 signal to the process
#            os.kill(pid, sig)
#
#            try:
#                # Wait for the process to finish
#                _, status = os.waitpid(pid, 0)
#
#                # Check the exit status of the process
#                if os.WIFEXITED(status):
#                    return os.WEXITSTATUS(status)
#                else:
#                    # Handle abnormal termination if needed
#                    logger.warning('abnormal termination')
#                    return None
#            except OSError as exc:
#                # Handle errors related to waiting for the process
#                logger.warning(f"error waiting for process {pid}: {exc}")
#                return None
#
#        except OSError as exc:
#            # Handle errors, such as process not found
#            logger.warning(f"error sending signal to process {pid}: {exc}")
#            return None

#        try:
#            # Send SIGUSR1 signal to the process
#            os.kill(pid, sig)
#
#            # Wait for the process to finish
#            _, status = os.waitpid(pid, 0)
#
#            # Check the exit status of the process
#            if os.WIFEXITED(status):
#                return os.WEXITSTATUS(status)
#            else:
#                # Handle abnormal termination if needed
#                return None
#        except OSError as exc:
#            # Handle errors, such as process not found
#            logger.warning(f"exception caught: {exc}")
#            return None

#    def rename_log_files(self, iteration: int):
#        """
#        Rename log files.
#
#        :param iteration: iteration (int).
#        """
#        names = [self.__preprocess_stdout_name, self.__preprocess_stderr_name,
#                 self.__postprocess_stdout_name, self.__postprocess_stderr_name]
#        for name in names:
#            if os.path.exists(name):
#                os.rename(name, name + f'{iteration}')
#            else:
#                logger.warning(f'cannot rename {name} since it does not exist')
