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
# - Mario Lassnig, mario.lassnig@cern.ch, 2016-2017
# - Daniel Drizhuk, d.drizhuk@gmail.com, 2017
# - Paul Nilsson, paul.nilsson@cern.ch, 2017-26
# - Wen Guan, wen.guan@cern.ch, 2018
# - Alexey Anisenkov, anisyonk@cern.ch, 2018

"""
Control interface to data API.

This module manages all data transfer operations for pilot jobs, including stage-in of input files
and stage-out of output files and logs. It operates as a control layer, orchestrating data transfers
through a system of "copytools."

The core of this module is a set of threads that continuously monitor queues for jobs that require
data transfers:
- `copytool_in`: This thread handles the stage-in of input files for jobs. It retrieves jobs from
  the `data_in` queue, determines the appropriate copytool to use, and initiates the transfer.
- `copytool_out`: This thread manages the stage-out of output files. Once a job has finished
  execution, it is placed in the `data_out` queue, and this thread handles the upload of
  output files to the appropriate storage elements.
- `queue_monitoring`: This thread monitors the status of the data transfer queues and handles
  jobs that have either completed or failed the transfer process.

The actual data transfer logic is abstracted away into "copytools," which are individual modules
located in the `pilot/copytool/` directory. Each copytool is responsible for a specific transfer
protocol or technology, such as Rucio, xrdcp, etc. This module interacts with the copytools
through the `StageInClient` and `StageOutClient` classes from the `pilot.api.data` module, which
provide a unified interface for initiating transfers regardless of the underlying copytool used.

The selection of which copytool to use is determined by the site configuration and the protocols
supported by the storage elements involved in the transfer. This allows for a flexible and
extensible data transfer framework that can be adapted to different computing environments.
"""

import logging
import os
import time
import traceback
import queue
from collections import namedtuple
from copy import copy as copy_object
from typing import Any, Optional
from pathlib import Path

from pilot.api.data import (
    StageInClient,
    StageOutClient
)
from pilot.api.es_data import StageInESClient
from pilot.control.job import send_state
from pilot.common.errorcodes import ErrorCodes
from pilot.common.exception import (
    ExcThread,
    FileHandlingFailure,
    LogFileCreationFailure,
    NoSuchFile,
    PilotException,
)
from pilot.info import JobData, rsestatus
from pilot.util.auxiliary import (
    set_pilot_state,
    check_for_final_server_update
)
from pilot.util.common import should_abort
from pilot.util.config import config
from pilot.util.constants import (
    LOG_TRANSFER_DONE,
    LOG_TRANSFER_FAILED,
    LOG_TRANSFER_IN_PROGRESS,
    LOG_TRANSFER_NOT_DONE,
    MAX_KILL_WAIT_TIME,
    PILOT_POST_LOG_TAR,
    PILOT_POST_STAGEIN,
    PILOT_POST_STAGEOUT,
    PILOT_PRE_LOG_TAR,
    PILOT_PRE_STAGEIN,
    PILOT_PRE_STAGEOUT,
    SERVER_UPDATE_RUNNING,
    UTILITY_BEFORE_STAGEIN
)
from pilot.util.container import execute
from pilot.util.filehandling import (
    copy,
    find_files_with_pattern,
    get_directory_size,
    remove,
    rename_xrdlog,
    write_file,
)
from pilot.util.https import get_base_urls
from pilot.util.middleware import (
    containerise_middleware,
    use_middleware_script
)
from pilot.util.processes import threads_aborted
from pilot.util.proxy import remove_job_proxies
from pilot.util.queuehandling import (
    declare_failed_by_kill,
    put_in_queue
)
from pilot.util.timing import add_to_pilot_timing
from pilot.util.tracereport import TraceReport
from pilot.util.tracesender import get_or_create_sender

logger = logging.getLogger(__name__)

errors = ErrorCodes()


def control(queues: namedtuple, traces: Any, args: object) -> None:
    """Set up data control threads.

    Starts the ``copytool_in``, ``copytool_out``, and ``queue_monitoring``
    threads, then blocks until ``args.graceful_stop`` is set, joining each
    thread and propagating any exceptions that were deposited in the thread's
    bucket queue.

    Args:
        queues: Internal queues for job handling.
        traces: Tuple containing internal pilot states.
        args: Pilot arguments (e.g. containing queue name, queuedata
            dictionary, etc.).
    """
    targets = {'copytool_in': copytool_in, 'copytool_out': copytool_out, 'queue_monitoring': queue_monitoring}
    threads = [ExcThread(bucket=queue.Queue(), target=target, kwargs={'queues': queues, 'traces': traces, 'args': args},
                         name=name) for name, target in list(targets.items())]  # Python 2/3

    _ = [thread.start() for thread in threads]

    # if an exception is thrown, the graceful_stop will be set by the ExcThread class run() function
    try:
        while not args.graceful_stop.is_set():
            for thread in threads:
                bucket = thread.get_bucket()
                try:
                    exc = bucket.get(block=False)
                except queue.Empty:
                    pass
                else:
                    # exc_type, exc_obj, exc_trace = exc
                    _, exc_obj, _ = exc
                    logger.warning("thread \'%s\' received an exception from bucket: %s", thread.name, exc_obj)

                    # deal with the exception
                    # ..

                thread.join(0.1)
                time.sleep(0.1)

            time.sleep(0.5)
    except Exception as exc:
        logger.warning(f"exception caught while handling threads: {exc}")
    finally:
        logger.info('all data control threads have been joined')

    logger.debug('data control ending since graceful_stop has been set')
    if args.abort_job.is_set():
        if traces.pilot['command'] == 'aborting':
            logger.warning('jobs are aborting')
        elif traces.pilot['command'] == 'abort':
            logger.warning('data control detected a set abort_job (due to a kill signal)')
            traces.pilot['command'] = 'aborting'

            # find all running jobs and stop them, find all jobs in queues relevant to this module
            #abort_jobs_in_queues(queues, args.signal)

    # proceed to set the job_aborted flag?
    if threads_aborted(caller='control'):
        logger.debug('will proceed to set job_aborted')
        args.job_aborted.set()

    logger.info('[data] control thread has finished')


def skip_special_files(job: JobData) -> None:
    """Consult user-defined code to skip files during stage-in.

    ATLAS user code will skip DBRelease files, for example, since they
    should already be available in CVMFS.

    Args:
        job: Job object.
    """
    pilot_user = os.environ.get('PILOT_USER', 'generic').lower()
    user = __import__(f'pilot.user.{pilot_user}.common', globals(), locals(), [pilot_user], 0)
    try:
        user.update_stagein(job)
    except Exception as error:
        logger.warning('caught exception: %s', error)


def update_indata(job: JobData) -> None:
    """Remove files marked as ``no_transfer`` from the stage-in list.

    Args:
        job: Job object whose ``indata`` list is modified in place.
    """
    toberemoved = []
    for fspec in job.indata:
        if fspec.status == 'no_transfer':
            toberemoved.append(fspec)
    for fspec in toberemoved:
        logger.info('removing fspec object (lfn=%s) from list of input files', fspec.lfn)
        job.indata.remove(fspec)


def get_trace_report_variables(job: JobData, label: str = 'stage-in') -> tuple:
    """Return variables needed for creating the trace report.

    Args:
        job: Job object.
        label: Stage direction, either ``'stage-in'`` or ``'stage-out'``.

    Returns:
        A 3-tuple of ``(event_type, localsite, remotesite)`` strings.
    """
    event_type = "get_sm" if label == 'stage-in' else "put_sm"
    if job.is_analysis():
        event_type += "_a"
    data = job.indata if label == 'stage-in' else job.outdata
    localsite = remotesite = get_rse(data)

    return event_type, localsite, remotesite


def create_trace_report(job: JobData, label: str = 'stage-in') -> TraceReport:
    """Create and initialise a trace report object.

    Args:
        job: Job object.
        label: Stage direction, either ``'stage-in'`` or ``'stage-out'``.

    Returns:
        An initialised :class:`~pilot.util.tracereport.TraceReport` instance.
    """
    event_type, localsite, remotesite = get_trace_report_variables(job, label=label)
    trace_report = TraceReport(pq=os.environ.get('PILOT_SITENAME', ''), localSite=localsite, remoteSite=remotesite,
                               dataset="", eventType=event_type, workdir=job.workdir)
    trace_report.init(job)

    return trace_report


def get_stagein_client(job: JobData, args: object, label: str = 'stage-in') -> tuple:
    """Return the appropriate stage-in client and associated activities.

    Selects either a standard :class:`~pilot.api.data.StageInClient` or an
    event-service :class:`~pilot.api.es_data.StageInESClient` depending on
    whether the job is an event-service merge job.

    Args:
        job: Job object.
        args: Pilot args object.
        label: Stage direction; always ``'stage-in'`` for this function.

    Returns:
        A 3-tuple of ``(client, activity, storage_activities)`` where
        *client* is the stage-in client instance, *activity* is the primary
        copytool activity string, and *storage_activities* is the ordered list
        of storage activity names used to resolve DDM endpoints.
    """
    # create the trace report
    trace_report = create_trace_report(job, label=label)

    if job.is_eventservicemerge:
        client = StageInESClient(job.infosys, logger=logger, trace_report=trace_report)
        activity = 'es_events_read'
        storage_activities = ['read_lan']
    else:
        client = StageInClient(job.infosys, logger=logger, trace_report=trace_report,
                               ipv=args.internet_protocol_version, workdir=job.workdir)
        activity = 'read_lan'

        is_unified = job.infosys.queuedata.type == 'unified' if job.infosys else None
        is_analysis = job.is_analysis()
        storage_activities = ['read_lan_analysis', 'read_lan'] if is_unified and is_analysis else ['read_lan']

    return client, activity, storage_activities


def containerised_stage_in(job: JobData, args: object, label: str) -> None:
    """Run the stage-in script (in a container) and share the RSE status with it.

    The script runs in another process: it gets the RSE status already downloaded by the pilot
    through a file in the job work directory, and any status it downloads itself is kept by the
    pilot afterwards, so that CRIC is not contacted more often than once per cache period.
    Failures are logged; the outcome is read from the file statuses by the caller.

    Args:
        job: Job object.
        args: Pilot args object.
        label: Label for the trace report (``stage-in``).
    """
    rsestatus.export_cache(job.workdir)
    try:
        eventtype, localsite, remotesite = get_trace_report_variables(job, label=label)
        containerise_middleware(job, args, job.indata, eventtype, localsite, remotesite,
                                label=label,
                                container_type=job.infosys.queuedata.container_type.get("middleware"))
    except PilotException as error:
        logger.warning('stage-in containerisation threw a pilot exception: %s', error)
    except Exception as error:  # pylint: disable=broad-exception-caught
        logger.warning('stage-in containerisation threw an exception: %s', error)
        logger.error(traceback.format_exc())
    finally:
        rsestatus.import_cache(job.workdir, remove=True)


def _stage_in(args: object, job: JobData) -> bool:
    """Orchestrate the full stage-in pipeline for a job.

    Skips special files (e.g. DBRelease), removes ``no_transfer`` entries,
    then either runs stage-in inside a middleware container or invokes the
    data API directly.  Records pre/post timing and sets
    ``PILOT_JOB_STATE=stageincompleted``.

    Args:
        args: Pilot args object.
        job: Job object.

    Returns:
        ``True`` if all input files were successfully staged in, ``False``
        otherwise.
    """
    # tested ok:
    #logger.info('testing sending SIGUSR1')
    #import signal
    #os.kill(os.getpid(), signal.SIGUSR1)

    # write time stamps to pilot timing file
    add_to_pilot_timing(job.jobid, PILOT_PRE_STAGEIN, time.time(), args)

    # the rucio traces are sent in the background, so that they do not delay the stage-in
    get_or_create_sender(job)

    # any DBRelease files should not be staged in
    skip_special_files(job)

    # now that the trace report has been created, remove any files that are not to be transferred (DBRelease files) from the indata list
    update_indata(job)

    label = 'stage-in'

    # should stage-in be done by a script (for containerisation) or by invoking the API (ie classic mode)?
    use_container = use_middleware_script(job.infosys.queuedata.container_type.get("middleware"))
    if use_container:
        logger.info('stage-in will be done in a container')
        containerised_stage_in(job, args, label)
    else:
        try:
            logger.info('stage-in will not be done in a container')

            client, activity, storage_activities = get_stagein_client(job, args, label)
            logger.info(f'activity={activity}, storage_activities={storage_activities}')
            use_pcache = job.infosys.queuedata.use_pcache
            logger.debug(f'use_pcache={use_pcache}')
            # get the proper input file destination (normally job.workdir unless stager workflow)
            jobworkdir = job.workdir  # there is a distinction for mv copy tool on ND vs non-ATLAS
            workdir = get_proper_input_destination(job.workdir, args.input_destination_dir)
            logger.debug(f'workdir={workdir}')
            kwargs = {'workdir': workdir,
                      'cwd': job.workdir,
                      'usecontainer': False,
                      'use_pcach': use_pcache,
                      'use_bulk': False,
                      'use_vp': job.use_vp,
                      'catchall': job.infosys.queuedata.catchall,
                      'checkinputsize': True,
                      'rucio_host': args.rucio_host,
                      'jobworkdir': jobworkdir,
                      'args': args,
                      'job': job}  # for dev purposes at DESY

            logger.debug(f'kwargs={kwargs}')
            client.prepare_sources(job.indata)
            client.prepare_inputddms(job.indata, storage_activities)
            logger.info('prepared sources - will now transfer files')
            client.transfer(job.indata, activity=activity, **kwargs)
        except PilotException as error:
            error_msg = traceback.format_exc()
            logger.error(error_msg)
            msg = errors.format_diagnostics(error.get_error_code(), error_msg)
            job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(error.get_error_code(), msg=msg)
        except Exception as error:
            logger.error('failed to stage-in: error=%s', error)
        else:
            # only the data API will know if the input file sizes should be included in size checks
            for fspec in job.indata:
                if not fspec.checkinputsize:
                    job.checkinputsize = False
                    break  # it's enough to check one file
            logger.debug(f'checkinputsize={job.checkinputsize}')

    logger.info('summary of transferred files:')
    for infile in job.indata:
        status = infile.status if infile.status else "(not transferred)"
        logger.info(" -- lfn=%s, status_code=%s, status=%s", infile.lfn, infile.status_code, status)

    # write time stamps to pilot timing file

    # MOVE THIS TO AFTER REMOTE FILE OPEN HAS BEEN VERIFIED (actually just before the payload starts)
    add_to_pilot_timing(job.jobid, PILOT_POST_STAGEIN, time.time(), args)

    remain_files = [infile for infile in job.indata if infile.status not in ['remote_io', 'transferred', 'no_transfer']]
    if not remain_files:
        logger.info("stage-in finished")
    else:
        logger.info("stage-in failed")
    os.environ['PILOT_JOB_STATE'] = 'stageincompleted'

    return not remain_files


def get_proper_input_destination(workdir: str, input_destination_dir: str) -> str:
    """Return the correct input-file destination directory.

    Normally returns ``workdir``.  When the pilot was started with
    ``--input-file-destination`` (stager workflow), that directory is
    preferred provided it already exists; otherwise ``workdir`` is used as a
    fallback.

    Args:
        workdir: Job work directory.
        input_destination_dir: Optional override directory from the pilot
            ``--input-file-destination`` option.

    Returns:
        The resolved destination directory path.
    """
    if input_destination_dir:
        if not os.path.exists(input_destination_dir):
            logger.warning(f'input file destination does not exist: {input_destination_dir} (defaulting to {workdir})')
            destination = workdir
        else:
            destination = input_destination_dir
    else:
        destination = workdir

    logger.info(f'will use input file destination: {destination}')

    return destination


def get_rse(data: Any, lfn: str = "") -> str:
    """Return the DDM endpoint (RSE) for a given LFN.

    If *lfn* is not provided, the ``ddmendpoint`` of the first file in
    *data* is returned.  Returns ``"unknown"`` when the endpoint cannot be
    determined.

    Args:
        data: List of :class:`~pilot.info.filespec.FileSpec` objects.
        lfn: Local file name to look up.  When empty, the first entry's
            endpoint is returned.

    Returns:
        The DDM endpoint string, or ``"unknown"`` if not found.
    """
    rse = ""

    if lfn == "":
        try:
            return data[0].ddmendpoint
        except Exception as error:
            logger.warning("exception caught: %s", error)
            logger.warning("end point is currently unknown")
            return "unknown"

    for fspec in data:
        if fspec.lfn == lfn:
            rse = fspec.ddmendpoint

    if rse == "":
        logger.warning("end point is currently unknown")
        rse = "unknown"

    return rse


def write_output(filename: str, output: str) -> None:
    """Write command output to a file.

    Args:
        filename: Destination file path.
        output: Command stdout or stderr content to write.
    """
    try:
        write_file(filename, output, unique=True)
    except PilotException as error:
        logger.warning('failed to write utility output to file: %s, %s', error, output)
    else:
        logger.debug('wrote %s', filename)


def write_utility_output(workdir: str, step: str, stdout: str, stderr: str) -> None:
    """Write utility command output to per-step log files in the job workdir.

    Produces ``<workdir>/<step>_stdout.txt`` and
    ``<workdir>/<step>_stderr.txt``.  For example, *step* ``"xcache"``
    yields ``xcache_stdout.txt`` and ``xcache_stderr.txt``.

    Args:
        workdir: Job work directory.
        step: Utility step label (e.g. ``"xcache"``).
        stdout: Command standard output.
        stderr: Command standard error.
    """
    # dump to files
    write_output(os.path.join(workdir, step + '_stdout.txt'), stdout)
    write_output(os.path.join(workdir, step + '_stderr.txt'), stderr)


def copytool_in(queues: namedtuple, traces: Any, args: object) -> None:  # noqa: C901
    """Main stage-in thread.

    Continuously pulls jobs from ``queues.data_in``, runs any pre-stage-in
    utility commands, calls :func:`_stage_in`, and routes the job to either
    ``queues.finished_data_in`` or ``queues.failed_data_in`` depending on the
    outcome.

    Args:
        queues: Internal queues for job handling.
        traces: Tuple containing internal pilot states.
        args: Pilot arguments (e.g. containing queue name, queuedata
            dictionary, etc.).
    """
    abort = False
    while not args.graceful_stop.is_set() and not abort:
        time.sleep(0.5)
        try:
            # abort if kill signal arrived too long time ago, ie loop is stuck
            current_time = int(time.time())
            if args.kill_time and current_time - args.kill_time > MAX_KILL_WAIT_TIME:
                logger.warning('loop has run for too long time after first kill signal - will abort')
                break

            # extract a job to stage-in its input
            job = queues.data_in.get(block=True, timeout=1)

            # convert the base URLs for trf downloads to a list (most likely from an empty string)
            base_urls = get_base_urls(args.baseurls)

            # does the user want to execute any special commands before stage-in?
            pilot_user = os.environ.get('PILOT_USER', 'generic').lower()
            user = __import__(f'pilot.user.{pilot_user}.common', globals(), locals(), [pilot_user], 0)  # Python 2/3
            cmd = user.get_utility_commands(job=job, order=UTILITY_BEFORE_STAGEIN, base_urls=base_urls)
            if cmd:
                _, stdout, stderr = execute(cmd.get('command'))
                logger.debug('stdout=%s', stdout)
                logger.debug('stderr=%s', stderr)

                # perform any action necessary after command execution (e.g. stdout processing)
                kwargs = {'label': cmd.get('label', 'utility'), 'output': stdout}
                user.post_prestagein_utility_command(**kwargs)

                # write output to log files
                write_utility_output(job.workdir, cmd.get('label', 'utility'), stdout, stderr)

            # place it in the current stage-in queue (used by the jobs' queue monitoring)
            put_in_queue(job, queues.current_data_in)

            # ready to set the job in running state
            send_state(job, args, 'running')

            # note: when sending a state change to the server, the server might respond with 'tobekilled'
            if job.state == 'failed':
                logger.warning('job state is \'failed\' - order log transfer and abort copytool_in()')
                job.stageout = 'log'  # only stage-out log file
                put_in_queue(job, queues.data_out)
                break

            os.environ['SERVER_UPDATE'] = SERVER_UPDATE_RUNNING

            if args.abort_job.is_set():
                traces.pilot['command'] = 'abort'
                logger.warning('copytool_in detected a set abort_job pre stage-in (due to a kill signal)')
                declare_failed_by_kill(job, queues.failed_data_in, args.signal)
                if args.graceful_stop.is_set():
                    break

            if _stage_in(args, job):
                if args.abort_job.is_set():
                    traces.pilot['command'] = 'abort'
                    logger.warning('copytool_in detected a set abort_job post stage-in (due to a kill signal)')
                    declare_failed_by_kill(job, queues.failed_data_in, args.signal)
                    if args.graceful_stop.is_set():
                        break

                put_in_queue(job, queues.finished_data_in)
                # remove the job from the current stage-in queue
                _job = queues.current_data_in.get(block=True, timeout=1)
                if _job:
                    logger.debug('job %s has been removed from the current_data_in queue', _job.jobid)

                # now create input file metadata if required by the payload
                if os.environ.get('PILOT_ES_EXECUTOR_TYPE', 'generic') == 'generic':
                    pilot_user = os.environ.get('PILOT_USER', 'generic').lower()
                    try:
                        user = __import__(f'pilot.user.{pilot_user}.metadata', globals(), locals(), [pilot_user], 0)
                        file_dictionary = get_input_file_dictionary(job.indata)
                        xml = user.create_input_file_metadata(file_dictionary, job.workdir)
                        logger.info('created input file metadata:\n%s', xml)
                    except ModuleNotFoundError as exc:
                        logger.warning(f'no such module: {exc} (will not create input file metadata)')

                if args.pod and args.workflow == 'stager':
                    # files can now be moved to init dir, which will be the same as the PANDA_WORKDIR for the jupyter user
                    for fspec in job.indata:
                        path = os.path.join(job.workdir, fspec.lfn)
                        if os.path.exists(path):
                            dest = os.environ.get('PILOT_WORKDIR')
                            cmd = f"mv {path} {dest}"
                            ec, _, stderr = execute(cmd)
                            if ec:
                                logger.warning(f'move failed: {stderr}')
                            else:
                                logger.info(f"moved file {path} to {dest}")
                        else:
                            logger.warning(f'path does not exist: {path}')

                    # stage-out log file
                    #job.stageout = "log"
                    #if not _stage_out_new(job, args):
                    #    logger.info(f"job {job.jobid} failed during stage-out of log, adding job object to failed_data_outs queue")
                    #    put_in_queue(job, queues.failed_data_out)
                    #else:
                    #    logger.info(f"job {job.jobid} has finished")
                    #    put_in_queue(job, queues.finished_jobs)

                    # this job is now to be monitored, so add it to the monitored_payloads queue
                    put_in_queue(job, queues.monitored_payloads)

                    logger.info('stage-in thread is no longer needed - terminating')
                    abort = True
                    break
                    #args.job_aborted.set()
                    #args.graceful_stop.set()
            else:
                # remove the job from the current stage-in queue
                _job = queues.current_data_in.get(block=True, timeout=1)
                if _job:
                    logger.debug('job %s has been removed from the current_data_in queue', _job.jobid)
                logger.warning('stage-in failed, adding job object to failed_data_in queue')
                job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(errors.STAGEINFAILED)
                set_pilot_state(job=job, state="failed")
                traces.pilot['error_code'] = job.piloterrorcodes[0]
                put_in_queue(job, queues.failed_data_in)
                # do not set graceful stop if pilot has not finished sending the final job update
                # i.e. wait until SERVER_UPDATE is DONE_FINAL
                check_for_final_server_update(args.update_server)
                args.graceful_stop.set()

        except queue.Empty:
            continue

    if abort:
        logger.debug('an abort was received - finishing stage-in thread')

    # proceed to set the job_aborted flag?
    if threads_aborted(caller='copytool_in') and args.workflow != 'stager':  # only finish this thread in stager mode
        logger.debug('will proceed to set job_aborted')
        args.job_aborted.set()

    logger.info('[data] copytool_in thread has finished')


def copytool_out(queues: namedtuple, traces: Any, args: object) -> None:  # noqa: C901
    """Main stage-out thread.

    Continuously pulls jobs from ``queues.data_out`` and calls
    :func:`_stage_out_new`.  Successfully staged-out jobs are placed in
    ``queues.finished_data_out``; failures go to ``queues.failed_data_out``.

    Args:
        queues: Internal queues for job handling.
        traces: Tuple containing internal pilot states.
        args: Pilot arguments (e.g. containing queue name, queuedata
            dictionary, etc.).
    """
    cont = True
    if args.graceful_stop.is_set():
        logger.debug('graceful_stop already set - do not start copytool_out thread')

    processed_jobs = []
    while cont:

        time.sleep(0.5)

        # abort if kill signal arrived too long time ago, ie loop is stuck
        current_time = int(time.time())
        if args.kill_time and current_time - args.kill_time > MAX_KILL_WAIT_TIME:
            logger.warning('loop has run for too long time after first kill signal - will abort')
            break

        # check for abort, print useful messages and include a 1 s sleep
        abort = should_abort(args, label='data:copytool_out')
        try:
            job = queues.data_out.get(block=True, timeout=1)
            if job:
                # hack to prevent stage-out to be called more than once for same job object (can apparently happen
                # in multi-output jobs)
                # should not be necessary unless job object is added to queues.data_out more than once - check this
                # for multiple output files
                if processed_jobs:
                    if is_already_processed(queues, processed_jobs):
                        continue

                logger.info('will perform stage-out for job id=%s', job.jobid)

                if args.abort_job.is_set():
                    traces.pilot['command'] = 'abort'
                    logger.warning('copytool_out detected a set abort_job pre stage-out (due to a kill signal)')
                    declare_failed_by_kill(job, queues.failed_data_out, args.signal)
                    if abort:
                        break

                if _stage_out_new(job, args):
                    if args.abort_job.is_set():
                        traces.pilot['command'] = 'abort'
                        logger.warning('copytool_out detected a set abort_job post stage-out (due to a kill signal)')
                        #declare_failed_by_kill(job, queues.failed_data_out, args.signal)
                        if args.graceful_stop.is_set():
                            break

                    #queues.finished_data_out.put(job)
                    processed_jobs.append(job.jobid)
                    put_in_queue(job, queues.finished_data_out)
                    logger.debug('job object added to finished_data_out queue')
                else:
                    #queues.failed_data_out.put(job)
                    put_in_queue(job, queues.failed_data_out)
                    logger.debug('job object added to failed_data_out queue')
            else:
                logger.debug('no returned job - why no exception?')
        except queue.Empty:
            if abort:
                cont = False
                break
            continue

        if abort:
            cont = False
            break

    # proceed to set the job_aborted flag?
    if threads_aborted(caller='copytool_out'):
        logger.debug('will proceed to set job_aborted')
        args.job_aborted.set()

    logger.info('[data] copytool_out thread has finished')


def is_already_processed(queues: namedtuple, processed_jobs: list) -> bool:
    """Check whether any job in the stage-out queues has already been processed.

    This is a fail-safe guard against a job with multiple output files being
    added to ``queues.data_out`` more than once.

    Args:
        queues: Queues object.
        processed_jobs: List of job IDs that have already been staged out.

    Returns:
        ``True`` if a previously processed job ID is found in the current
        ``finished_data_out`` or ``failed_data_out`` queue snapshots, ``False``
        otherwise.
    """
    snapshots = list(queues.finished_data_out.queue) + list(queues.failed_data_out.queue)
    jobids = [obj.jobid for obj in snapshots]
    found = False

    for jobid in processed_jobs:
        if jobid in jobids:
            logger.warning('output from job %s has already been staged out', jobid)
            found = True
            break
    if found:
        time.sleep(5)

    return found


def get_input_file_dictionary(indata: list) -> dict:
    """Build an input-file dictionary mapping GUIDs to local file paths.

    For files in ``remote_io`` status the TURL is used; otherwise the LFN is
    used.  Any environment variables embedded in the value are expanded.

    Args:
        indata: List of :class:`~pilot.info.filespec.FileSpec` objects.

    Returns:
        A dictionary of ``{guid: path}`` entries.
    """
    ret = {}

    for fspec in indata:
        ret[fspec.guid] = fspec.turl if fspec.status == 'remote_io' else fspec.lfn
        ret[fspec.guid] = os.path.expandvars(ret[fspec.guid])

        # correction for ND and mv
        # in any case use the lfn instead of pfn since there are trf's that have problems with pfn's
        if not ret[fspec.guid]:   # this case never works (turl/lfn is always non empty), deprecated code?
            ret[fspec.guid] = fspec.lfn

    return ret


def remove_input_output_files(workdir: str, files: list) -> None:
    """Remove input and output files from the work directory.

    Args:
        workdir: Work directory path.
        files: List of file names (not full paths) to remove.
    """
    for fname in files:
        path = os.path.join(workdir, fname)
        if os.path.exists(path):
            logger.info(f'removing file: {path}')
            remove(path)


def create_log(workdir: str, logfile_name: str, tarball_name: str, cleanup: bool,  # noqa: C901
               input_files: Optional[list] = None, output_files: Optional[list] = None,
               piloterrors: Optional[list] = None, debugmode: bool = False) -> None:  # noqa: C901
    """Create the log tarball for the job.

    Copies special files (xrootd logs, heartbeat file, workernode map) into
    the work directory, optionally runs user cleanup, removes input/output
    files, then creates a ``.tgz`` archive.  The finished tarball is also
    copied back into ``workdir`` so that containerised stage-out can find it.

    Args:
        workdir: Work directory for the job.
        logfile_name: Desired name of the output log archive (e.g.
            ``"log.tgz"``).  If empty, tarball creation is skipped.
        tarball_name: Name used for the intermediate renamed directory
            (e.g. ``"tarball_PandaJob_<id>_<queue>"``).
        cleanup: Whether to run user-defined pre-tar cleanup.
        input_files: Input file names to remove before tarring.
        output_files: Output file names to remove before tarring.
        piloterrors: List of Pilot-assigned error codes passed to the user
            cleanup function.
        debugmode: Whether debug mode is enabled (affects cleanup behaviour).

    Raises:
        LogFileCreationFailure: If the tar command itself raises an exception.
        PilotException: If the tar command exits with a non-zero exit code
            (including timeout).
    """
    if input_files is None:
        input_files = []
    if output_files is None:
        output_files = []
    if piloterrors is None:
        piloterrors = []
    logger.debug(f'preparing to create log file (debug mode={debugmode})')

    # PILOT_HOME is the launch directory of the pilot (or the one specified in pilot options as pilot workdir)
    pilot_home = os.environ.get('PILOT_HOME', os.getcwd())
    current_dir = os.getcwd()
    if pilot_home != current_dir:
        os.chdir(pilot_home)

    # copy special files if they exist (could be made experiment specific if there's a need for it)
    copy_special_files(workdir)

    # a job proxy (payload proxy or unified dispatch user proxy) must never be included in the log
    remove_job_proxies(workdir)

    # perform special cleanup (user specific) prior to log file creation
    if cleanup:
        pilot_user = os.environ.get('PILOT_USER', 'generic').lower()
        user = __import__(f'pilot.user.{pilot_user}.common', globals(), locals(), [pilot_user], 0)  # Python 2/3
        user.remove_redundant_files(workdir, piloterrors=piloterrors, debugmode=debugmode)

    # remove any present input/output files before tarring up workdir
    remove_input_output_files(workdir, input_files + output_files)

    if logfile_name is None or len(logfile_name.strip('/ ')) == 0:
        logger.info('skipping tarball creation, since the logfile_name is empty')
        return

    newworkdir = os.path.join(os.path.dirname(workdir), tarball_name)
    orgworkdir = workdir
    os.rename(workdir, newworkdir)
    workdir = newworkdir
    dirsize = get_directory_size(workdir)
    timeout = get_tar_timeout(dirsize)
    fullpath = os.path.join(current_dir, logfile_name)  # /some/path/to/dirname/log.tgz
    logger.info(f'will create archive {fullpath} using timeout={timeout} s for directory size={dirsize} MB')

    try:
        # add e.g. sleep 200; before tar command to test time-out
        cmd = f"pwd;tar cvfz {fullpath} {tarball_name} --dereference --one-file-system; echo $?"
        exit_code, stdout, stderr = execute(cmd, timeout=timeout)
    except Exception as error:
        raise LogFileCreationFailure(error) from error
    if pilot_home != current_dir:
        os.chdir(pilot_home)
    logger.debug(f'stdout: {stdout}')

    try:
        os.rename(workdir, orgworkdir)
    except OSError as error:
        logger.debug(f'exception caught when renaming workdir: {error} (ignore)')

    if exit_code:
        diagnostics = f'tarball creation failed with exit code: {exit_code}, stdout={stdout}, stderr={stderr}'
        logger.warning(diagnostics)
        if exit_code == errors.COMMANDTIMEDOUT:
            exit_code = errors.LOGCREATIONTIMEOUT
        raise PilotException(diagnostics, code=exit_code)

    # final step, copy the log file into the workdir - otherwise containerized stage-out won't work
    try:
        copy(fullpath, orgworkdir)
    except (NoSuchFile, FileHandlingFailure) as exc:
        logger.warning(f'caught exception when copying tarball: {exc}')


def copy_special_files(tardir: str) -> None:
    """Copy special pilot files into the directory to be tarred.

    Copies xrootd log files (pattern controlled by ``$XRD_LOGFILE``), the
    pilot heartbeat file, and the workernode map files into *tardir* so they
    are included in the job log archive.

    Args:
        tardir: Path to the directory that will be archived.
    """
    # general pattern, typically xrdlog.txt. The pilot might produce multiple files, xrdlog.txt-LFN1..N
    xrd_logfile = os.environ.get('XRD_LOGFILE', None)
    pilot_home = os.environ.get('PILOT_HOME', None)

    if xrd_logfile:
        # xrootd is then expected to have produced a corresponding log file
        if pilot_home:
            #suffix = Path(xrd_logfile).suffix  # .txt
            stem = Path(xrd_logfile).stem  # xrdlog

            # in case the payload also produced an xrdlog.txt file, rename it
            rename_xrdlog('payload')

            # find all log files
            matching_files = find_files_with_pattern(pilot_home, f'{stem}*')
            for logfile in matching_files:
                path = os.path.join(pilot_home, logfile)
                try:
                    copy(path, tardir)
                except (NoSuchFile, FileHandlingFailure) as exc:
                    logger.warning(f'caught exception when copying {logfile}: {exc}')
        else:
            logger.warning(f'cannot look for {xrd_logfile} since PILOT_HOME was not set')

    path = os.path.join(pilot_home, config.Pilot.pilot_heartbeat_file)
    if os.path.exists(path):
        try:
            copy(path, tardir)
        except (NoSuchFile, FileHandlingFailure) as exc:
            logger.warning(f'caught exception when copying {path}: {exc}')
    else:
        logger.warning(f'cannot find pilot heartbeat file: {path}')

    # store the workernode map
    try:
        path = os.path.join(pilot_home, config.Workernode.map)
        if os.path.exists(path):
            copy(path, tardir)
        path = os.path.join(pilot_home, config.Workernode.gpu_map)
        if os.path.exists(path):
            copy(path, tardir)
    except (NoSuchFile, FileHandlingFailure) as exc:
        logger.warning(f'failed to copy workernode map: {exc}')


def get_tar_timeout(dirsize: float) -> int:
    """Return a tar timeout in seconds scaled to the directory size.

    Uses a simple linear formula capped at 3 hours.  If *dirsize* is
    ``None`` (unknown), the maximum timeout is returned.

    Args:
        dirsize: Directory size in MB, or ``None`` if unknown.

    Returns:
        Timeout in seconds, between 30 and 10800 (3 hours).
    """
    timeout_max = 3 * 3600  # 3 hours
    timeout_min = 30
    timeout = timeout_min + int(60.0 + dirsize / 5.0) if dirsize else timeout_max

    return min(timeout, timeout_max)


def refresh_job_proxies_before_stageout() -> None:
    """Renew the unified dispatch user proxy before stage-out if it is about to expire.

    During the payload, the job monitor renews it (see verify_job_proxy() in pilot.util.monitoring),
    but it stops doing so once the job has moved on to stage-out, which may take a long time. The
    renewal is performed here in the stage-out thread itself, before the proxy is switched in. A
    failure is only logged; the stage-out is attempted with the current proxy regardless.
    """
    if not os.environ.get('X509_UNIFIED_DISPATCH'):
        return

    pilot_user = os.environ.get('PILOT_USER', 'generic').lower()
    userproxy = __import__(f'pilot.user.{pilot_user}.proxy', globals(), locals(), [pilot_user], 0)
    verify_job_proxies = getattr(userproxy, 'verify_job_proxies', None)
    if not verify_job_proxies:
        return

    exit_code, diagnostics = verify_job_proxies(proxy_ids=('unified',))
    if exit_code:
        logger.warning(f'unified dispatch user proxy could not be renewed before stage-out: {diagnostics}')


def allow_rse_status_ranking(job: JobData, altstageout: bool) -> bool:
    """Decide if an unavailable (e.g. in downtime) output RSE may be replaced by an available one (ATLASPANDA-1714).

    Using another RSE than the primary one means using the alternative storage, so this is
    only done when alternative stage-out is allowed for the job, and only for production jobs.
    The queue can switch the RSE status ordering off with ``RSE_STATUS_ORDER=off`` in the catchall.

    Args:
        job: Job object.
        altstageout: True if alternative stage-out is allowed for the job.

    Returns:
        True if the output RSEs may be ranked by status.
    """
    if not altstageout:
        return False
    if job.is_analysis():
        logger.debug('output RSEs will not be ranked by status for user analysis jobs')
        return False

    return True


def rank_container_destinations(job: JobData, xdata: list, activity: list) -> None:
    """Replace unavailable output RSEs before a containerised stage-out (ATLASPANDA-1714).

    The containerised stage-out script resolves the destinations itself, but it keeps a
    destination that is set and allowed. Only the files whose destination is replaced are
    changed here; they are marked as alt-staged. Failures are logged and ignored.

    Args:
        job: Job object.
        xdata: List of :class:`~pilot.info.filespec.FileSpec` objects to transfer.
        activity: Ordered list of storage activities.
    """
    try:
        client = StageOutClient(job.infosys, logger=logger, workdir=job.workdir)
        ranked = [copy_object(fspec) for fspec in xdata]
        client.prepare_destinations(ranked, activity, alt_exclude=list(filter(None, [job.nucleus])), rank_by_status=True)
    except Exception as error:  # pylint: disable=broad-exception-caught
        logger.warning(f'failed to rank the output RSEs by status: {error}')
        return

    for fspec, ranked_fspec in zip(xdata, ranked):
        if ranked_fspec.is_altstaged and ranked_fspec.ddmendpoint != fspec.ddmendpoint:
            logger.info(f'lfn={fspec.lfn}: destination {fspec.ddmendpoint or "(not set)"} replaced by {ranked_fspec.ddmendpoint}')
            fspec.ddmendpoint = ranked_fspec.ddmendpoint
            fspec.is_altstaged = True


def _do_stageout(job: JobData, args: object, xdata: list, activity: list, title: str, ipv: str = 'IPv6') -> bool:
    """Use the ``StageOutClient`` in the Data API to perform stage-out.

    This function orchestrates the stage-out process, including a fallback mechanism known as
    "alternative stage-out." This allows the pilot to attempt transferring output files to a
    secondary storage element (RSE) if the primary one fails.

    The alternative stage-out logic is as follows:
    1.  **Initial Transfer Attempt**: The function first calls `client.transfer()` to attempt
        uploading all files to their primary destination RSEs. Crucially, if alternative
        stage-out is enabled for the job (`job.allow_altstageout()` is True), the `transfer`
        method is called with `raise_exception=False`. This ensures that if a transfer fails,
        the function does not immediately exit but continues execution, allowing for a retry.

    2.  **Failure Detection**: After the initial attempt, the code checks for any files that
        were not successfully transferred by creating a `remain_files` list.

    3.  **Conditions for Retry**: An alternative stage-out is attempted only if all of the
        following conditions are met:
        a. The job is configured to allow alternative stage-out (`altstageout` is True).
        b. There are files remaining that failed the first transfer attempt (`remain_files` is not empty).
        c. Every file that failed has an alternative destination defined (`has_altstorage` is True).
           The alternative destination is stored in the `ddmendpoint_alt` attribute of the file spec.

    4.  **Executing the Alternative Transfer**: If the conditions are met, the function iterates
        through the list of failed files. For each file, it swaps the primary destination
        (`entry.ddmendpoint`) with the alternative one (`entry.ddmendpoint_alt`).

    5.  **Second Transfer Attempt**: The `client.transfer()` method is called a second time.
        The `StageOutClient` will now attempt to transfer the previously failed files to their
        newly assigned alternative destinations. Files that were successfully transferred in the
        first attempt are ignored.

    The function returns `True` only if all files are successfully transferred after these
    attempts.

    The rucio host is internally set by Rucio via the client config file. This can be set directly as a pilot option
    --rucio-host.

    Args:
        job: Job object.
        args: Pilot args object.
        xdata: List of :class:`~pilot.info.filespec.FileSpec` objects to
            transfer.
        activity: Copytool activity or ordered list of activities used to
            resolve copytools.
        title: Human-readable label for the transfer type (``"output"`` or
            ``"log"``), used only in log messages.
        ipv: Internet protocol version (e.g. ``"IPv6"``).

    Returns:
        ``True`` if all files were successfully transferred, ``False``
        otherwise.
    """
    logger.info('prepare to stage-out %d %s file(s)', len(xdata), title)
    label = 'stage-out'

    # the rucio traces are sent in the background (before the final server update), so that they do not delay the stage-out
    get_or_create_sender(job)

    # should stage-in be done by a script (for containerisation) or by invoking the API (ie classic mode)?
    use_container = use_middleware_script(job.infosys.queuedata.container_type.get("middleware"))
    # use_container = use_middleware_script(job.infosys.queuedata.container_type.get("middleware")) if title != 'log' else False

    # make sure the unified dispatch user proxy is not about to expire before it is used for the stage-out
    refresh_job_proxies_before_stageout()

    # switch the X509_USER_PROXY on unified dispatch queues (restore later in this function)
    x509_unified_dispatch = os.environ.get('X509_UNIFIED_DISPATCH', '')
    x509_org = os.environ.get('X509_USER_PROXY', '')
    if x509_unified_dispatch and os.path.exists(x509_unified_dispatch):
        os.environ['X509_USER_PROXY'] = x509_unified_dispatch
        logger.info(f'switched proxy on unified dispatch queue: X509_USER_PROXY={x509_unified_dispatch}')
    else:
        logger.debug(f'will not switch proxy since X509_UNIFIED_DISPATCH={x509_unified_dispatch}, '
                     f'os.path.exists(x509_unified_dispatch)={os.path.exists(x509_unified_dispatch)}, '
                     f'X509_USER_PROXY={x509_org}')

    if use_container:
        logger.info('stage-out will be done in a container')
        try:
            if allow_rse_status_ranking(job, job.allow_altstageout()):
                rank_container_destinations(job, xdata, activity)
            eventtype, localsite, remotesite = get_trace_report_variables(job, label=label)
            containerise_middleware(job, args, xdata, eventtype, localsite, remotesite,
                                    label=label,
                                    container_type=job.infosys.queuedata.container_type.get("middleware"))
        except PilotException as error:
            logger.warning('stage-out containerisation threw a pilot exception: %s', error)
        except Exception as error:
            logger.warning('stage-out containerisation threw an exception: %s', error)
    else:
        try:
            logger.info('stage-out will not be done in a container')

            # create the trace report
            trace_report = create_trace_report(job, label=label)

            client = StageOutClient(job.infosys, logger=logger, trace_report=trace_report, ipv=ipv, workdir=job.workdir)
            kwargs = {'workdir': job.workdir, 'cwd': job.workdir, 'usecontainer': False, 'job': job,
                      'output_dir': args.output_dir, 'catchall': job.infosys.queuedata.catchall,
                      'rucio_host': args.rucio_host}  #, mode='stage-out')
            #is_unified = job.infosys.queuedata.type == 'unified'
            # prod analy unification: use destination preferences from PanDA server for unified queues
            #if not is_unified:
            #    client.prepare_destinations(xdata, activity)  ## FIX ME LATER: split activities: for astorages and for copytools (to unify with ES workflow)

            altstageout = job.allow_altstageout()

            ## FIX ME LATER: split activities: for `astorages` and `copytools` (to unify with ES workflow)
            client.prepare_destinations(xdata, activity, alt_exclude=list(filter(None, [job.nucleus])),
                                        rank_by_status=allow_rse_status_ranking(job, altstageout))

            client.transfer(xdata, activity, raise_exception=not altstageout, **kwargs)
            remain_files = [entry for entry in xdata if entry.require_transfer()]
            # check if alt stageout can be applied (all remain files must have alt storage declared ddmendpoint_alt)
            has_altstorage = all(entry.ddmendpoint_alt and entry.ddmendpoint != entry.ddmendpoint_alt for entry in remain_files)

            logger.info('alt stage-out settings: %s, allow_altstageout=%s, remain_files=%s, has_altstorage=%s',
                        activity, altstageout, len(remain_files), has_altstorage)

            if altstageout and remain_files and has_altstorage:  # apply alternative stageout for failed transfers
                for entry in remain_files:
                    entry.ddmendpoint = entry.ddmendpoint_alt
                    entry.ddmendpoint_alt = None
                    entry.is_altstaged = True

                logger.info('alt stage-out will be applied for remain=%s files (previously failed)', len(remain_files))
                f = [entry.lfn for entry in remain_files]
                job.piloterrordiags.append(f'Alternative stage-out for {f}')
                client.transfer(xdata, activity, **kwargs)

        except PilotException as error:
            error_msg = traceback.format_exc()
            logger.error(error_msg)
            msg = errors.format_diagnostics(error.get_error_code(), error_msg)
            job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(error.get_error_code(), msg=msg)
        except Exception:
            logger.error(traceback.format_exc())
            # do not raise the exception since that will prevent also the log from being staged out
            # error = PilotException("stageOut failed with error=%s" % e, code=ErrorCodes.STAGEOUTFAILED)
        else:
            logger.debug('stage-out client completed')

    if x509_unified_dispatch and os.path.exists(x509_unified_dispatch):
        os.environ['X509_USER_PROXY'] = x509_org
        os.environ['X509_UNIFIED_DISPATCH'] = ''
        remove(x509_unified_dispatch)
        logger.info(f'switched back proxy on unified dispatch queue: X509_USER_PROXY={x509_org} (reset X509_UNIFIED_DISPATCH)')

    logger.info('summary of transferred files:')
    for entry in xdata:
        logger.info(" -- lfn=%s, status_code=%s, status=%s", entry.lfn, entry.status_code, entry.status or "(not transferred)")

    remain_files = [entry for entry in xdata if entry.status not in ['transferred']]

    return not remain_files


def _log_stageout_fallback(job: JobData, logfile: Any, codes_before: list) -> bool:
    """Hand a log whose transfer failed to the pilot user's fallback, if it has one.

    A log the fallback takes is held where the experiment recovers it, and its failed transfer does not fail the
    job: the error codes added since ``codes_before`` are removed. The log stays out of the file info sent to the
    server, which therefore sees it as not transferred.

    Args:
        job: Job object.
        logfile: FileSpec of the log file.
        codes_before: pilot error codes before the log transfer was attempted.

    Returns:
        True if the user plugin took the log, False otherwise.
    """
    pilot_user = os.environ.get('PILOT_USER', 'generic').lower()
    try:
        user = __import__(f'pilot.user.{pilot_user}.common', globals(), locals(), [pilot_user], 0)
    except ImportError as error:
        logger.warning(f'no user module for the log stage-out fallback: {error}')
        return False
    fallback = getattr(user, 'log_stageout_fallback', None)
    if fallback is None:
        return False
    try:
        held = bool(fallback(job, logfile))
    except Exception as error:
        logger.warning(f'log stage-out fallback failed: {error}')
        return False
    if held:
        for code in [code for code in job.piloterrorcodes if code not in codes_before]:
            errors.remove_error_code(code)
        logger.warning(f'log transfer failed; {logfile.lfn} is held by the {pilot_user} fallback')
    return held


def _stage_out_new(job: JobData, args: object) -> bool:
    """Stage out all output files for a job.

    When ``job.stageout`` is ``'log'``, only the log file is transferred.
    Creates the log tarball (via :func:`create_log`) before staging it out.
    Records pre/post timing, generates ``job.fileinfo``, and sets the job
    state to ``"finished"`` or ``"failed"`` as appropriate.

    Args:
        job: Job object.
        args: Pilot args object.

    Returns:
        ``True`` if all required transfers succeeded, ``False`` otherwise.
    """
    #logger.info('testing sending SIGUSR1')
    #import signal
    #os.kill(os.getpid(), signal.SIGUSR1)

    # write time stamps to pilot timing file
    add_to_pilot_timing(job.jobid, PILOT_PRE_STAGEOUT, time.time(), args)

    is_success = True

    if not job.outdata or job.is_eventservice:
        logger.info('this job does not have any output files, only stage-out log file')
        job.stageout = 'log'

    is_unified = job.infosys.queuedata.type == 'unified'
    is_analysis = job.is_analysis()
    activities = ['write_lan_analysis', 'write_lan', 'w'] if is_unified and is_analysis else ['write_lan', 'w']

    if job.stageout != 'log':  ## do stage-out output files
        if not _do_stageout(job, args, job.outdata, activities, title='output',
                            ipv=args.internet_protocol_version):
            is_success = False
            logger.warning('transfer of output file(s) failed')

    if job.stageout in {'log', 'all'} and job.logdata:  ## do stage-out log files
        # prepare log file, consider only 1st available log file
        status = job.get_status('LOG_TRANSFER')
        if status != LOG_TRANSFER_NOT_DONE:
            logger.warning('log transfer already attempted')
            return False

        job.status['LOG_TRANSFER'] = LOG_TRANSFER_IN_PROGRESS
        logfile = job.logdata[0]

        # write time stamps to pilot timing file
        current_time = time.time()
        add_to_pilot_timing(job.jobid, PILOT_PRE_LOG_TAR, current_time, args)

        try:
            tarball_name = f'tarball_PandaJob_{job.jobid}_{job.infosys.pandaqueue}'
            create_log(job.workdir, logfile.lfn, tarball_name, args.cleanup,
                       input_files=[fspec.lfn for fspec in job.indata],
                       output_files=[fspec.lfn for fspec in job.outdata],
                       piloterrors=job.piloterrorcodes, debugmode=job.debug)
        except LogFileCreationFailure as error:
            logger.warning(f'failed to create tar file: {error}')
            set_pilot_state(job=job, state="failed")
            job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(errors.LOGFILECREATIONFAILURE)
            return False
        except PilotException as error:
            logger.warning(f'failed to create tar file: {error}')
            set_pilot_state(job=job, state="failed")
            if 'timed out' in error.get_detail():
                delta = int(time.time() - current_time)
                msg = f'tar command for log file creation timed out after {delta} s: {error.get_detail()}'
            else:
                msg = error.get_detail()
            job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(error.get_error_code(), msg=msg)
            return False

        # write time stamps to pilot timing file
        add_to_pilot_timing(job.jobid, PILOT_POST_LOG_TAR, time.time(), args)

        codes_before = list(job.piloterrorcodes)
        if not (_do_stageout(job, args, [logfile], ['pl'] + activities, title='log', ipv=args.internet_protocol_version) or
                _log_stageout_fallback(job, logfile, codes_before)):
            is_success = False
            logger.warning('log transfer failed')
            job.status['LOG_TRANSFER'] = LOG_TRANSFER_FAILED
        else:
            job.status['LOG_TRANSFER'] = LOG_TRANSFER_DONE
    elif not job.logdata:
        logger.info('no log was defined - will not create log file')
        job.status['LOG_TRANSFER'] = LOG_TRANSFER_DONE

    # write time stamps to pilot timing file
    add_to_pilot_timing(job.jobid, PILOT_POST_STAGEOUT, time.time(), args)

    # generate fileinfo details to be sent to Panda
    job.fileinfo = generate_fileinfo(job)

    # WARNING THE FOLLOWING RESETS ANY PREVIOUS STAGEOUT ERRORS
    if not is_success:
        # set error code + message (a more precise error code might have been set already)
        job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(errors.STAGEOUTFAILED)
        set_pilot_state(job=job, state="failed")
        logger.warning('stage-out failed')
        return False

    logger.info('stage-out finished correctly')

    if not job.state or (job.state and job.state == 'stageout'):  # is the job state already set? if so, don't change the state (unless it's the stageout state)
        logger.debug(f'changing job state from {job.state} to finished')
        set_pilot_state(job=job, state="finished")

    return is_success


def generate_fileinfo(job: JobData) -> dict:
    """Generate file-info details to be sent to PanDA.

    Builds a dictionary of successfully transferred output and log files,
    including GUID, file size, checksum, TURL, and DDM endpoint.

    Args:
        job: Job object.

    Returns:
        A dictionary keyed by LFN, where each value is a dict containing
        ``guid``, ``fsize``, checksum key/value, ``surl``, and ``endpoint``.
    """
    fileinfo = {}
    checksum_type = config.File.checksum_type if config.File.checksum_type == 'adler32' else 'md5sum'
    for entry in job.outdata + job.logdata:
        if entry.status in {'transferred'}:
            dat = {
                'guid': entry.guid,
                'fsize': entry.filesize,
                f'{checksum_type}': entry.checksum.get(config.File.checksum_type),
                'surl': entry.turl
            }
            if True or entry.is_altstaged:  # always report output RSE (ATLASPANDA-604)
                dat['endpoint'] = entry.ddmendpoint

            fileinfo[entry.lfn] = dat

    return fileinfo


def queue_monitoring(queues: namedtuple, traces: Any, args: object) -> None:
    """Monitor data transfer queues and route jobs to their final destinations.

    Continuously polls ``failed_data_in``, ``finished_data_out``, and
    ``failed_data_out`` queues.  Failed stage-in jobs have their log staged
    out before being routed to ``failed_jobs``.  Successfully staged-out jobs
    go to ``finished_jobs`` (or ``failed_jobs`` if the payload itself failed).

    Args:
        queues: Internal queues for job handling.
        traces: Tuple containing internal pilot states.
        args: Pilot arguments (e.g. containing queue name, queuedata
            dictionary, etc.).
    """
    while True:  # will abort when graceful_stop has been set
        time.sleep(0.5)
        if traces.pilot['command'] == 'abort':
            logger.warning('data queue monitor saw the abort instruction')
            args.graceful_stop.set()

        # abort in case graceful_stop has been set, and less than 30 s has passed since MAXTIME was reached (if set)
        # (abort at the end of the loop)
        abort = should_abort(args, label='data:queue_monitoring')

        # monitor the failed_data_in queue
        try:
            job = queues.failed_data_in.get(block=True, timeout=1)
        except queue.Empty:
            pass
        else:
            # stage-out log file then add the job to the failed_jobs queue
            job.stageout = "log"
            if not _stage_out_new(job, args):
                logger.info("job %s failed during stage-in and stage-out of log, adding job object to failed_data_outs queue", job.jobid)
                put_in_queue(job, queues.failed_data_out)
            else:
                logger.info("job %s failed during stage-in, adding job object to failed_jobs queue", job.jobid)
                put_in_queue(job, queues.failed_jobs)

        # monitor the finished_data_out queue
        try:
            job = queues.finished_data_out.get(block=True, timeout=1)
        except queue.Empty:
            pass
        else:
            # use the payload/transform exitCode from the job report if it exists
            if job.transexitcode == 0 and job.exitcode == 0 and job.piloterrorcodes == []:
                logger.info('finished stage-out for finished payload, adding job to finished_jobs queue')
                #queues.finished_jobs.put(job)
                put_in_queue(job, queues.finished_jobs)
            else:
                logger.info('finished stage-out (of log) for failed payload')
                #queues.failed_jobs.put(job)
                put_in_queue(job, queues.failed_jobs)

        # monitor the failed_data_out queue
        try:
            job = queues.failed_data_out.get(block=True, timeout=1)
        except queue.Empty:
            pass
        else:
            # attempt to upload the log in case the previous stage-out failure was not an SE error
            job.stageout = "log"
            set_pilot_state(job=job, state="failed")
            if not _stage_out_new(job, args):
                logger.info("job %s failed during stage-out", job.jobid)

            put_in_queue(job, queues.failed_jobs)

        if abort:
            break

    # proceed to set the job_aborted flag?
    if threads_aborted(caller='queue_monitoring'):
        logger.debug('will proceed to set job_aborted')
        args.job_aborted.set()

    logger.info('[data] queue_monitor thread has finished')
