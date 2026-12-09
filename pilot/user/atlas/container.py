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
# - Paul Nilsson, paul.nilsson@cern.ch, 2017-26
# - Alexander Bogdanchikov, Alexander.Bogdanchikov@cern.ch, 2019-20

"""Functions related to containerisation for ATLAS."""

from __future__ import annotations
import fcntl
import json
import logging
import os
import re
import select
import shlex
import subprocess
import time

from collections.abc import Callable
from typing import Any

# for user container test: import urllib

from pilot.common.errorcodes import ErrorCodes
from pilot.common.exception import (
    PilotException,
    FileHandlingFailure
)
from pilot.common.pilotcache import get_pilot_cache
from pilot.user.atlas.setup import (
    get_asetup,
    get_file_system_root_path
)
from pilot.info import (
    InfoService,
    infosys,
    JobData
)
from pilot.util.config import config
from pilot.util.constants import get_rucio_client_version
from pilot.util.container import obscure_token
from pilot.util.filehandling import (
    grep,
    remove,
    write_file
)
from pilot.util.proxy import copy_proxy_for_container

logger = logging.getLogger(__name__)
errors = ErrorCodes()
pilot_cache = get_pilot_cache()


def do_use_container(**kwargs: Any) -> bool:
    """Decide whether to use a container or not.

    Args:
        **kwargs: dictionary of key-word arguments.

    Returns:
        bool: True if function has decided that a container should be used, False otherwise.
    """
    # to force no container use: return False
    use_container = False

    job = kwargs.get('job', False)
    copytool = kwargs.get('copytool', False)
    if job:
        # for user jobs, TRF option --containerImage must have been used, ie imagename must be set
        if job.imagename and job.imagename != 'NULL':
            use_container = True
        elif not (job.platform or job.alrbuserplatform):
            use_container = False
        else:
            queuedata = job.infosys.queuedata
            container_name = queuedata.container_type.get("pilot")
            if container_name:
                use_container = True
    elif copytool:
        # override for copytools - use a container for stage-in/out
        use_container = True

    return use_container


def wrapper(executable: str, **kwargs: Any) -> Callable[..., Any]:
    """Wrap given function for any container specific usage.

    This function will be called by pilot.util.container.execute() and prepends the executable with a container command.

    Args:
        executable: command to be executed.
        **kwargs: dictionary of key-word arguments.

    Returns:
        Callable: executable wrapped with container command.
    """
    workdir = kwargs.get('workdir', '.')
    pilot_home = os.environ.get('PILOT_HOME', '')
    job = kwargs.get('job', None)

    if workdir == '.' and pilot_home != '':
        workdir = pilot_home

    # if job.imagename (from --containerimage <image>) is set, then always use raw singularity/apptainer
    if config.Container.setup_type == "ALRB":  # and job and not job.imagename:
        fctn = alrb_wrapper
    else:
        fctn = container_wrapper
    return fctn(executable, workdir, job=job, inference_file_prepared=kwargs.get('inference_file_prepared', False))


def extract_platform_and_os(platform: str) -> str:
    """Extract the platform and OS substring from platform.

    Args:
        platform: platform info, e.g. "x86_64-slc6-gcc48-opt".

    Returns:
        str: extracted platform specifics, e.g. "x86_64-slc6". In case of failure, return the full platform.
    """
    pattern = r"([A-Za-z0-9_-]+)-.+-.+"
    found = re.findall(re.compile(pattern), platform)

    if found:
        ret = found[0]
    else:
        logger.warning(f"could not extract architecture and OS substring using pattern={pattern} from "
                       f"platform={platform} (will use {platform} for image name)")
        ret = platform

    return ret


def get_grid_image(platform: str) -> str:
    """Return the full path to the singularity/apptainer grid image.

    Args:
        platform: E.g. "x86_64-slc6".

    Returns:
        str: full path to grid image.
    """
    if not platform or platform == "":
        platform = "x86_64-slc6"
        logger.warning(f"using default platform={platform} (cmtconfig not set)")

    arch_and_os = extract_platform_and_os(platform)
    image = arch_and_os + ".img"
    _path1 = os.path.join(get_file_system_root_path(), "atlas.cern.ch/repo/containers/images/apptainer")
    _path2 = os.path.join(get_file_system_root_path(), "atlas.cern.ch/repo/containers/images/singularity")
    paths = tuple(path for path in (_path1, _path2) if os.path.isdir(path))
    _path = paths[0]
    path = os.path.join(_path, image)
    if not os.path.exists(path):
        image = 'x86_64-centos7.img'
        logger.warning(f'path does not exist: {path} (trying with image {image} instead)')
        path = os.path.join(_path, image)
        if not os.path.exists(path):
            logger.warning(f'path does not exist either: {path}')
            path = ""

    return path


def get_middleware_type() -> str:
    """Return the middleware type from the container type.

    E.g. container_type = 'singularity:pilot;docker:wrapper;container:middleware'
    get_middleware_type() -> 'container', meaning that middleware should be taken from the container. The default
    is otherwise 'workernode', i.e. middleware is assumed to be present on the worker node.

    Returns:
        str: middleware_type.
    """
    middleware_type = ""
    container_type = infosys.queuedata.container_type

    middleware = 'middleware'
    if container_type and container_type != "" and middleware in container_type:
        try:
            container_names = container_type.split(';')
            for name in container_names:
                _split = name.split(':')
                if middleware == _split[0]:
                    middleware_type = _split[1]
        except IndexError as exc:
            logger.warning(f"failed to parse the container name: {container_type}, {exc}")
    else:
        # logger.warning("container middleware type not specified in queuedata")
        # no middleware type was specified, assume that middleware is present on worker node
        middleware_type = "workernode"

    return middleware_type


def extract_atlas_setup(asetup: str, swrelease: str) -> tuple[str, str]:
    """Extract the asetup command from the full setup command for jobs that have a defined release.

    export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase;
      source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh --quiet;source $AtlasSetup/scripts/asetup.sh
    -> $AtlasSetup/scripts/asetup.sh, export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase; source
         ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh --quiet;

    Args:
        asetup: full asetup command.
        swrelease: ATLAS release.

    Returns:
        tuple[str, str]: extracted asetup command, cleaned up full asetup command without asetup.sh.
    """
    if not swrelease:
        return '', ''

    try:
        # source $AtlasSetup/scripts/asetup.sh
        asetup = asetup.strip()
        atlas_setup = asetup.split(';')[-1] if not asetup.endswith(';') else asetup.split(';')[-2]
        # export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase;
        #   source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh --quiet;
        cleaned_atlas_setup = asetup.replace(atlas_setup, '').replace(';;', ';')
        atlas_setup = atlas_setup.replace('source ', '')
    except AttributeError as exc:
        logger.debug(f'exception caught while extracting asetup command: {exc}')
        atlas_setup = ''
        cleaned_atlas_setup = ''

    return atlas_setup, cleaned_atlas_setup


def extract_full_atlas_setup(cmd: str, atlas_setup: str) -> tuple[str, str]:
    """Extract the full asetup (including options) from the payload setup command.

    atlas_setup is typically '$AtlasSetup/scripts/asetup.sh'.

    Args:
        cmd: full payload setup command.
        atlas_setup: asetup command.

    Returns:
        tuple[str, str]: extracted full asetup command, updated full payload setup command without asetup part.
    """
    updated_cmds = []
    extracted_asetup = ""

    if not atlas_setup:
        return extracted_asetup, cmd

    try:
        _cmd = cmd.split(';')
        for subcmd in _cmd:
            if atlas_setup in subcmd:
                extracted_asetup = subcmd
            else:
                updated_cmds.append(subcmd)
        updated_cmd = ';'.join(updated_cmds)
    except AttributeError as exc:
        logger.warning(f'exception caught while extracting full atlas setup: {exc}')
        updated_cmd = cmd

    return extracted_asetup, updated_cmd


def update_alrb_setup(cmd: str, use_release_setup: str) -> str:
    """Update the ALRB setup command.

    Add the ALRB_CONT_SETUPFILE in case the release setup file was created earlier (required available cvmfs).

    Args:
        cmd: full ALRB setup command.
        use_release_setup: should the release setup file be added to the setup command?

    Returns:
        str: updated ALRB setup command.
    """
    updated_cmds = []
    try:
        _cmd = cmd.split(';')
        for subcmd in _cmd:
            if subcmd.startswith('source ${ATLAS_LOCAL_ROOT_BASE}') and use_release_setup:
                updated_cmds.append(f'export ALRB_CONT_SETUPFILE="/srv/{config.Container.release_setup}"')
            updated_cmds.append(subcmd)
        updated_cmd = ';'.join(updated_cmds)
    except AttributeError as exc:
        logger.warning(f'exception caught while extracting full atlas setup: {exc}')
        updated_cmd = cmd

    return updated_cmd


# name of the script (in the job work directory) that ALRB sources inside the payload container
PROXY_PRESETUP_SCRIPT = 'pilot_proxy_presetup.sh'

# label of the payload container (other containers are labelled e.g. 'stage-in', 'stage-out', 'file-open')
PAYLOAD_LABEL = 'payload'

# matches any X509_USER_PROXY export in a command
PROXY_EXPORT_PATTERN = re.compile(r'export X509_USER_PROXY=[^;]*;')


def get_presetup_script_name(label: str = PAYLOAD_LABEL) -> str:
    """Return the name of the proxy presetup script for the container with the given label.

    Each container type has its own script, so that a script written for one container never
    affects another.

    Args:
        label: container label.

    Returns:
        str: script name (in the job work directory).
    """
    return PROXY_PRESETUP_SCRIPT if label == PAYLOAD_LABEL else f'pilot_proxy_presetup_{label}.sh'


def is_in_workdir(path: str, workdir: str) -> bool:
    """Check whether the given file is located directly in the work directory.

    Args:
        path: path to the file.
        workdir: job work directory.

    Returns:
        bool: True if the file is located directly in the work directory.
    """
    return bool(path and workdir) and os.path.dirname(os.path.abspath(path)) == os.path.abspath(workdir)


def write_proxy_presetup(x509: str, workdir: str, script_name: str = PROXY_PRESETUP_SCRIPT) -> bool:
    """Write the script that points a container to a proxy in /srv.

    ALRB copies the proxy given by X509_USER_PROXY into the container home when the container is
    started and points X509_USER_PROXY to that copy, so a proxy renewed by the pilot during the job
    would not be seen by the payload. The script is sourced inside the container (via
    ALRB_CONT_PRESETUP, before the ALRB setup) and points X509_USER_PROXY to the proxy in the
    work directory, which is mounted as /srv and renewed in place by the pilot.

    The script only contains the path to the proxy, never the proxy itself. It is only (re)written
    when its content changes, since it is requested once for the setup verification and once for
    the payload.

    Args:
        x509: path to the proxy (in the work directory).
        workdir: job work directory.
        script_name: name of the script (see get_presetup_script_name()).

    Returns:
        bool: True if the script is in place.
    """
    path = os.path.join(workdir, script_name)
    content = ("#!/bin/bash\n"
               "# Created by the PanDA pilot. Sourced inside the container via ALRB_CONT_PRESETUP, so that the\n"
               "# container uses the proxy in /srv (for the payload, renewed by the pilot during the job).\n"
               f"export X509_USER_PROXY=/srv/{os.path.basename(x509)}\n")
    try:
        if os.path.exists(path):
            with open(path, encoding='utf-8') as script:
                if script.read() == content:
                    return True
        with open(path, 'w', encoding='utf-8') as script:
            script.write(content)
        os.chmod(path, 0o644)
    except OSError as exc:
        logger.warning(f'failed to write {path}: {exc}')
        return False

    logger.info(f'wrote {path} (X509_USER_PROXY=/srv/{os.path.basename(x509)} inside the container)')

    return True


def get_alrb_presetup(x509: str, workdir: str, script_name: str = PROXY_PRESETUP_SCRIPT) -> str:
    """Return the ALRB_CONT_PRESETUP export for a proxy stored in the work directory.

    ALRB evaluates ALRB_CONT_PRESETUP as a command inside the container, before the ALRB setup. It
    is set to source a script written by the pilot (see write_proxy_presetup()), which points
    X509_USER_PROXY to the proxy as seen inside the container (the work directory is mounted as
    /srv). For the payload, this lets the running payload see a proxy renewed by the pilot. The
    script is sourced rather than executed, since an export in a child process would be lost.
    ALRB_CONT_PRESETUP must be set before the container is started. A proxy outside the work
    directory is not visible inside the container, so nothing is returned for it.

    A site-level ALRB_CONT_PRESETUP is respected, in which case nothing is returned either.

    Args:
        x509: path to the proxy used by the container.
        workdir: job work directory.
        script_name: name of the script (see get_presetup_script_name()).

    Returns:
        str: export command (ending with ';'), or an empty string.
    """
    if not is_in_workdir(x509, workdir):
        return ''

    if os.environ.get('ALRB_CONT_PRESETUP'):
        logger.warning(f"ALRB_CONT_PRESETUP is already set ({os.environ.get('ALRB_CONT_PRESETUP')}) - "
                       f"ALRB will copy {x509} into the container, and a running payload will not see a renewed proxy")
        return ''

    if not write_proxy_presetup(x509, workdir, script_name=script_name):
        return ''

    return f'export ALRB_CONT_PRESETUP="source /srv/{script_name}";'


def get_proxy_setup(x509: str, workdir: str, label: str = PAYLOAD_LABEL) -> str:
    """Return the part of a container command that gives the container its proxy.

    ALRB copies the proxy in X509_USER_PROXY (explicitly exported or inherited from the pilot's
    environment) into its own directories under ALRB_CONT_CHOME, i.e. the work directory. For a
    proxy in the work directory, X509_USER_PROXY is therefore unset and the container is pointed to
    the proxy via ALRB_CONT_PRESETUP instead (see get_alrb_presetup()), so that ALRB copies nothing.
    If the presetup cannot be used, X509_USER_PROXY is exported as before, so that the container is
    never left without a proxy.

    Args:
        x509: path to the proxy used by the container.
        workdir: job work directory.
        label: container label (see get_presetup_script_name()).

    Returns:
        str: command (ending with ';').
    """
    presetup = get_alrb_presetup(x509, workdir, script_name=get_presetup_script_name(label))
    if presetup:
        return 'unset X509_USER_PROXY;' + presetup

    return f'export X509_USER_PROXY={x509};'


def get_container_proxy_setup(x509: str, workdir: str, label: str) -> str:
    """Return the part of the command that gives a container other than the payload container its proxy.

    Used for the stage-in/out and file open containers, which run pilot code. A proxy outside the
    work directory (the pilot's own proxy) is copied into it for the duration of the container,
    since ALRB would otherwise copy it into its own directories, from where it would not be removed
    if the container were killed. The copy must be removed by the caller once the container has
    finished (see pilot.util.proxy.remove_container_proxies()). The choice of proxy is up to the
    caller.

    Args:
        x509: path to the proxy used by the container.
        workdir: job work directory.
        label: container label, e.g. 'stage-in', 'stage-out' or 'file-open'.

    Returns:
        str: command (ending with ';'), or an empty string if no proxy is given.
    """
    if not x509:
        return ''
    if is_in_workdir(x509, workdir):
        return get_proxy_setup(x509, workdir, label=label)

    fallback = f'export X509_USER_PROXY={x509};'
    if os.environ.get('ALRB_CONT_PRESETUP'):
        logger.warning(f"ALRB_CONT_PRESETUP is already set ({os.environ.get('ALRB_CONT_PRESETUP')}) - "
                       f"ALRB will copy {x509} into the {label} container")
        return fallback

    copy = copy_proxy_for_container(x509, label, workdir)
    if not copy:
        return fallback

    setup = get_proxy_setup(copy, workdir, label=label)
    if not setup.startswith('unset '):
        # the presetup script could not be written - let ALRB copy the original proxy instead
        remove(copy)
        return fallback

    return setup


def remove_proxy_exports(cmd: str) -> str:
    """Remove any X509_USER_PROXY export from the command that the container will execute.

    That command runs after ALRB_CONT_PRESETUP, so an export in it would override the proxy set there.

    Args:
        cmd: command the container will execute.

    Returns:
        str: updated command.
    """
    return PROXY_EXPORT_PATTERN.sub('', cmd)


def update_for_user_proxy(setup_cmd: str, cmd: str, is_analysis: bool = False, queue_type: str = '',
                          workdir: str = '') -> tuple[int, str, str, str]:
    """Add the X509 user proxy to the container sub command string if set, and remove it from the main container command.

    The payload proxy itself is no longer downloaded here. alrb_wrapper() is a command-string
    builder invoked from pilot.util.container.execute(), so it runs at least twice per job (once
    for the setup verification and once for the payload) and is reached too late for the job to
    be failed cleanly - a failed download used to leave the payload running under the pilot's own
    proxy. The download now happens once per job during job validation, in
    pilot.user.atlas.proxy.handle_payload_proxy(), and this function only consumes the result.

    A job proxy (payload proxy or unified dispatch user proxy) is given to the container via
    ALRB_CONT_PRESETUP with X509_USER_PROXY unset (see get_proxy_setup()). The pilot's own proxy
    (production jobs, or user jobs without a job proxy) is still exported and copied by ALRB.

    Args:
        setup_cmd: container setup command.
        cmd: command the container will execute.
        is_analysis: True for user job.
        queue_type: queue type (e.g. 'unified').
        workdir: job work directory (used to point ALRB to a job proxy that may be renewed).

    Returns:
        tuple[int, str, str, str]: exit_code, diagnostics, updated setup_cmd, updated cmd.
    """
    exit_code = 0
    diagnostics = ""

    x509 = os.environ.get('X509_UNIFIED_DISPATCH') or os.environ.get('X509_USER_PROXY', '')
    if x509 != "":
        # do not include the X509_USER_PROXY in the command the container will execute
        cmd = remove_proxy_exports(cmd)

        # use the payload proxy resolved during job validation, if there is one
        if is_analysis and queue_type != 'unified' and pilot_cache.payload_proxy:
            x509 = pilot_cache.payload_proxy
            logger.debug(f'using payload proxy: {x509}')

        if is_analysis and not is_in_workdir(x509, workdir):
            logger.warning(f'no job proxy available - the payload of this user job will use {x509}')

        # add the proxy setting to the container setup command (ends up before setupATLAS)
        setup_cmd = get_proxy_setup(x509, workdir) + setup_cmd

    return exit_code, diagnostics, setup_cmd, cmd


def set_platform(job: JobData, alrb_setup: str) -> str:
    """Set thePlatform variable and add it to the sub container command.

    Args:
        job: job object.
        alrb_setup: ALRB setup.

    Returns:
        str: updated ALRB setup.
    """
    if job.alrbuserplatform:
        alrb_setup += f'export thePlatform="{job.alrbuserplatform}";'
    elif job.preprocess and job.containeroptions:
        alrb_setup += f"export thePlatform=\"{job.containeroptions.get('containerImage')}\";"
    elif job.imagename:
        alrb_setup += f'export thePlatform="{job.imagename}";'
    elif job.platform:
        alrb_setup += f'export thePlatform="{job.platform}";'

    return alrb_setup


def _contains_contain_option(options: str) -> bool:
    """Return True if the given apptainer/singularity options string requests --contain mode.

    This covers the short forms -c / -C and the long forms --contain / --containall.

    Args:
        options: options string to inspect.

    Returns:
        bool: True if a contain flag is present.
    """
    import shlex
    try:
        tokens = shlex.split(options)
    except ValueError:
        tokens = options.split()
    for token in tokens:
        if token in ('-c', '-C', '--contain', '--containall'):
            return True
        # also catch combined short flags like -ci, -cip, -Ci etc.
        if token.startswith('-') and not token.startswith('--') and \
                ('c' in token[1:] or 'C' in token[1:]):
            return True
    return False


def _ensure_tmp_dir(workdir: str) -> str:
    """Create <workdir>/tmp if it does not exist and return its absolute path.

    The directory is used as the bind-mount source for /tmp inside the container
    when --contain mode is active.  Using the job workdir avoids the 64 MB tmpfs
    limit that apptainer imposes on its own /tmp, and the directory is cleaned up
    automatically when the batch job finishes.

    Args:
        workdir: job working directory.

    Returns:
        str: absolute path to the tmp directory.
    """
    tmp_dir = os.path.join(workdir, 'tmp')
    if not os.path.isdir(tmp_dir):
        try:
            os.makedirs(tmp_dir, exist_ok=True)
            logger.info(f'created tmp directory for container bind-mount: {tmp_dir}')
        except OSError as exc:
            logger.warning(f'failed to create tmp directory {tmp_dir}: {exc}')
    return tmp_dir


def get_container_options(container_options: str, workdir: str = '') -> str:
    """Get the container options from AGIS for the container execution command.

    For Raythena ES jobs, replace the -C with "" (otherwise IPC does not work, needed by yampl).

    When --contain / -c mode is active (either from AGIS options or from the pilot default),
    apptainer creates a small 64 MB tmpfs for /tmp which can be exhausted by payloads that
    write significant data there (e.g. user jobs that compile code).  To avoid this, the pilot
    creates a ``tmp`` subdirectory inside the job workdir and bind-mounts it over /tmp via the
    ``-B <workdir>/tmp:/tmp`` option.  The bind-mount is only added when a contain flag is
    detected and a ``workdir`` is provided.

    Args:
        container_options: container options from AGIS.
        workdir: job working directory used to create the tmp bind-mount.

    Returns:
        str: updated container command.
    """
    is_raythena = os.environ.get('PILOT_ES_EXECUTOR_TYPE', 'generic') == 'raythena'

    opts = ''
    # Set the singularity/apptainer options
    if container_options:
        # the event service payload cannot use -C/--containall since it will prevent yampl from working
        if is_raythena:
            if '-C' in container_options:
                container_options = container_options.replace('-C', '')
            if '--containall' in container_options:
                container_options = container_options.replace('--containall', '')
        if container_options:
            # if --contain / -c is active, bind-mount the job workdir's tmp subdir over /tmp so
            # the payload is not limited to the 64 MB apptainer tmpfs
            if workdir and _contains_contain_option(container_options):
                tmp_dir = _ensure_tmp_dir(workdir)
                container_options = container_options.rstrip() + f' -B {tmp_dir}:/tmp'
                logger.info(f'added -B {tmp_dir}:/tmp to container options to avoid apptainer tmpfs limit')
            opts += '-e "' + container_options + '"'
    # consider using options "-c -i -p" instead of "-C". The difference is that the latter blocks all environment
    # variables by default and the former does not
    # update: skip the -i to allow IPC, otherwise yampl won't work
    elif is_raythena:
        pass
        # opts += 'export ALRB_CONT_CMDOPTS=\\"$ALRB_CONT_CMDOPTS -c -i -p\\";'
    else:
        #opts += '-e \\"-C\\"'
        # default --contain mode: bind-mount the workdir tmp subdir over /tmp
        default_opts = '-c -i'
        if workdir:
            tmp_dir = _ensure_tmp_dir(workdir)
            default_opts += f' -B {tmp_dir}:/tmp'
            logger.info(f'added -B {tmp_dir}:/tmp to default container options to avoid apptainer tmpfs limit')
        opts += '-e "' + default_opts + '"'

    return opts


def alrb_wrapper(cmd: str, workdir: str, job: JobData = None, inference_file_prepared: bool = False) -> str:
    """Wrap the given command with the special ALRB setup for containers.

    E.g. cmd = /bin/bash hello_world.sh
    ->
    export thePlatform="x86_64-slc6-gcc48-opt el9"
    export ALRB_CONT_RUNPAYLOAD="cmd'
    setupATLAS -c $thePlatform

    Args:
        cmd: command to be executed in a container.
        workdir: (not used).
        job: job object.
        inference_file_prepared: True only for main payload launch with a prepared inference file.

    Returns:
        str: prepended command with singularity/apptainer execution command.
    """
    if workdir:  # bypass pylint warning
        pass
    if not job:
        logger.warning('the ALRB wrapper did not get a job object - cannot proceed')
        return cmd

    queuedata = job.infosys.queuedata
    container_name = queuedata.container_type.get("pilot")  # resolve container name for user=pilot
    if container_name:
        # first get the full setup, which should be removed from cmd (or ALRB setup won't work)
        _asetup = get_asetup()
        _asetup = fix_asetup(_asetup)
        # get_asetup()
        # -> export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase;source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh
        #     --quiet;source $AtlasSetup/scripts/asetup.sh
        # atlas_setup = $AtlasSetup/scripts/asetup.sh
        # clean_asetup = export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase;source
        #                   ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh --quiet;
        atlas_setup, clean_asetup = extract_atlas_setup(_asetup, job.swrelease)
        full_atlas_setup = get_full_asetup(cmd, 'source ' + atlas_setup) if atlas_setup and clean_asetup else ''

        # do not include 'clean_asetup' in the container script
        if clean_asetup and full_atlas_setup:
            cmd = cmd.replace(clean_asetup, '')
            # for stand-alone containers, do not include the full atlas setup either
            if job.imagename:
                cmd = cmd.replace(full_atlas_setup, '')

        # get_asetup(asetup=False)
        # -> export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase;source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh --quiet;

        # get simplified ALRB setup (export)
        alrb_setup = get_asetup(alrb=True, add_if=True)
        alrb_setup = fix_asetup(alrb_setup)

        # Redirect ALRB's container temp files into the per-job workdir via ALRB_CONT_CHOME.
        # See create_root_container_command for full rationale. This is the payload container
        # setup path; without it, ALRB_CONT_CHOME was only ever set for the remote-file-open
        # and stage-in/out containers, and the payload container fell back to sharing
        # $HOME/.alrb/container/scripts/ with every other pilot on the worker node.
        # Only set if not already defined, to respect any site-level override.
        if not os.environ.get('ALRB_CONT_CHOME'):
            alrb_setup += f'export ALRB_CONT_CHOME={job.workdir};'

        # get_asetup(alrb=True)
        # -> export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase;
        # get_asetup(alrb=True, add_if=True)
        # -> if [ -z "$ATLAS_LOCAL_ROOT_BASE" ]; then export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase; fi;

        # add user proxy if necessary (actually it should also be removed from cmd)
        exit_code, diagnostics, alrb_setup, cmd = update_for_user_proxy(alrb_setup, cmd, is_analysis=job.is_analysis(),
                                                                        queue_type=job.infosys.queuedata.type,
                                                                        workdir=job.workdir)
        if exit_code:
            job.piloterrordiag = diagnostics
            job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(exit_code)
        # set the platform info
        alrb_setup = set_platform(job, alrb_setup)

        # add the jobid to be used as an identifier for the payload running inside the container
        # it is used to identify the pid for the process to be tracked by the memory monitor
        if 'export PandaID' not in alrb_setup:
            alrb_setup += f"export PandaID={job.jobid};"

        # add TMPDIR
        cmd = "export TMPDIR=/srv;export GFORTRAN_TMPDIR=/srv;" + cmd
        cmd = cmd.replace(';;', ';')

        # get the proper release setup script name, and create the script if necessary
        release_setup, cmd = create_release_setup(cmd, atlas_setup, full_atlas_setup, job.swrelease,
                                                  job.workdir, queuedata.is_cvmfs)

        # correct full payload command in case preprocess command are used (ie replace trf with setupATLAS -c ..)
        if job.preprocess and job.containeroptions:
            cmd = replace_last_command(cmd, job.containeroptions.get('containerExec'))

        container_script = config.Container.container_script
        if not _write_alrb_payload_script(job, container_script, cmd, inference_file_prepared):
            return ""

        # add atlasLocalSetup command + options (overwrite the old cmd since the new cmd is the containerised version)
        cmd = add_asetup(job, alrb_setup, queuedata.is_cvmfs, release_setup, container_script, queuedata.container_options)

        # add any container options if set
        execargs = job.containeroptions.get('execArgs', None)
        if execargs:
            cmd += ' ' + execargs

        # prepend the docker login if necessary
        # does the pandasecrets dictionary contain any docker login info?
        pandasecrets = str(job.pandasecrets)
        if pandasecrets and "token" in pandasecrets and \
                has_docker_pattern(pandasecrets, pattern=r'docker://[^/]+/'):
            # if so, add it do the container script
            logger.info('adding sensitive docker login info')
            cmd = add_docker_login(cmd, job.pandasecrets)

        _cmd = obscure_token(cmd)  # obscure any token if present
        logger.debug(f'\n\nfinal command:\n\n{_cmd}\n')
    else:
        logger.warning('container name not defined in CRIC')

    return cmd


def _write_alrb_payload_script(job: JobData, container_script: str, cmd: str, inference_file_prepared: bool) -> bool:
    """Write the payload script and record its command after a successful write.

    Args:
        job: job object.
        container_script: payload script filename.
        cmd: command to be written.
        inference_file_prepared: True if the main payload needs the inference file.

    Returns:
        bool: True if the script was written and made executable.
    """
    # ALRB exposes the job workdir at /srv. For a prepared inference file,
    # explicitly use that directory and fail before the transform if unreadable.
    if inference_file_prepared:
        cmd = 'cd /srv && test -r inference_service.json || exit 1;' + cmd

    # write the full payload command to a script file
    if cmd:
        logger.info(f'command to be written to container script file:\n\n{container_script}:\n\n{cmd}\n')
    else:
        logger.warning('will not show container script file since the user token could not be obscured')
    try:
        write_file(os.path.join(job.workdir, container_script), cmd, mute=False)
        os.chmod(os.path.join(job.workdir, container_script), 0o755)
    except (FileHandlingFailure, OSError) as exc:
        logger.warning(f'exception caught: {exc}')
        return False

    # also store the command string in the job object
    job.command = cmd
    return True


def add_docker_login(cmd: str, pandasecrets: dict) -> str:
    """Add docker login to user command.

    The pandasecrets dictionary was found to contain login information (username + token). This function
    will add it to the payload command that will be run in the user container.

    Args:
        cmd: payload command.
        pandasecrets: panda secrets.

    Returns:
        str: updated payload command.
    """
    pattern = r'docker://[^/]+/'
    tmp = json.loads(pandasecrets)
    docker_tokens = tmp.get('DOCKER_TOKENS', None)
    if docker_tokens:
        try:
            docker_token = json.loads(docker_tokens)
            if docker_token:
                token_dict = docker_token[0]
                username = token_dict.get('username', None)
                token = token_dict.get('token', None)
                registry_path = token_dict.get('registry_path', None)
                if username and token and registry_path:
                    # extract the registry (e.g. docker://gitlab-registry.cern.ch/) from the path
                    try:
                        match = re.search(pattern, registry_path)
                        if match:
                            # cmd = f'docker login {match.group(0)} -u {username} -p {token}; ' + cmd
                            cmd = f'apptainer remote login -u {username} -p {token} {match.group(0)}; ' + cmd
                        else:
                            logger.warning(f'failed to extract registry from {registry_path}')
                    except re.error as regex_error:
                        err = str(regex_error)
                        entry = err.find('token')
                        err = err[:entry]  # cut away any token
                        logger.warning(f'error in regular expression: {err}')
                else:
                    logger.warning(
                        'either username, token, or registry_path was not set in DOCKER_TOKENS dictionary')
            else:
                logger.warning('failed to convert DOCKER_TOKENS str to dict')
        except json.JSONDecodeError as json_error:
            err = str(json_error)
            entry = err.find('token')
            err = err[:entry]  # cut away any token
            logger.warning(f'error decoding JSON data: {err}')
    else:
        logger.warning('failed to read DOCKER_TOKENS key from panda secrets')

    return cmd


def add_asetup(job: JobData, alrb_setup: str, is_cvmfs: bool, release_setup: str, container_script: str, container_options: str) -> str:
    """Add atlasLocalSetup and options to form the final payload command.

    Args:
        job: job object.
        alrb_setup: ALRB setup.
        is_cvmfs: True for cvmfs sites.
        release_setup: release setup.
        container_script: container script name.
        container_options: container options.

    Returns:
        str: final payload command.
    """
    # this should not be necessary after the extract_container_image() in JobData update
    # containerImage should have been removed already
    if '--containerImage' in job.jobparams:
        job.jobparams, container_path = remove_container_string(job.jobparams)
        if job.alrbuserplatform:
            if not is_cvmfs:
                alrb_setup += f'source ${{ATLAS_LOCAL_ROOT_BASE}}/user/atlasLocalSetup.sh -c {job.alrbuserplatform}'
        elif container_path != "":
            alrb_setup += f'source ${{ATLAS_LOCAL_ROOT_BASE}}/user/atlasLocalSetup.sh -c {container_path}'
        else:
            logger.warning(f'failed to extract container path from {job.jobparams}')
            alrb_setup = ""
        if alrb_setup and not is_cvmfs:
            alrb_setup += ' -d'
    else:
        alrb_setup += 'source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh '
        if job.platform or job.alrbuserplatform or job.imagename:
            alrb_setup += '-c $thePlatform'
            if not is_cvmfs:
                alrb_setup += ' -d'

    # update the ALRB setup command
    alrb_setup += f' -s {release_setup}'
    alrb_setup += ' -r /srv/' + container_script
    alrb_setup = alrb_setup.replace('  ', ' ').replace(';;', ';')

    # add container options (pass workdir so /tmp can be bind-mounted when --contain is active)
    alrb_setup += ' ' + get_container_options(container_options, workdir=job.workdir)
    alrb_setup = alrb_setup.replace('  ', ' ')
    cmd = alrb_setup

    # correct full payload command in case preprocess command are used (ie replace trf with setupATLAS -c ..)
    #if job.preprocess and job.containeroptions:
    #    logger.debug(f'will update cmd={cmd}')
    #    cmd = replace_last_command(cmd, 'source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh -c $thePlatform')
    #    logger.debug('updated cmd with containerImage')

    return cmd


def get_full_asetup(cmd: str, atlas_setup: str) -> str:
    """Extract the full asetup command from the payload execution command.

    (Easier that generating it again). We need to remove this command for stand-alone containers.
    Alternatively: do not include it in the first place (but this seems to trigger the need for further changes).
    atlas_setup is "source $AtlasSetup/scripts/asetup.sh", which is extracted in a previous step.
    The function typically returns: "source $AtlasSetup/scripts/asetup.sh 21.0,Athena,2020-05-19T2148,notest --makeflags='$MAKEFLAGS';".

    Args:
        cmd: payload execution command.
        atlas_setup: extracted atlas setup.

    Returns:
        str: full atlas setup.
    """
    pos = cmd.find(atlas_setup)
    cmd = cmd[pos:]  # remove everything before 'source $AtlasSetup/..'
    pos = cmd.find(';')
    cmd = cmd[:pos + 1]  # remove everything after the first ;, but include the trailing ;

    return cmd


def replace_last_command(cmd: str, replacement: str) -> str:
    """Replace the last command in cmd with given replacement.

    Args:
        cmd: command.
        replacement: replacement.

    Returns:
        str: updated command.
    """
    cmd = cmd.strip('; ')
    last_bit = cmd.split(';')[-1]
    cmd = cmd.replace(last_bit.strip(), replacement)

    return cmd


def create_release_setup(cmd: str, atlas_setup: str, full_atlas_setup: str, release: str, workdir: str, is_cvmfs: bool) -> tuple[str, str]:
    """Get the proper release setup script name, and create the script if necessary.

    This function also updates the cmd string (removes full asetup from payload command).

    Args:
        cmd: payload execution command.
        atlas_setup: asetup command.
        full_atlas_setup: full asetup command.
        release: software release, needed to determine Athena environment.
        workdir: job workdir.
        is_cvmfs: does the queue have cvmfs?

    Returns:
        tuple[str, str]: proper release setup name, updated cmd.
    """
    release_setup_name = '/srv/my_release_setup.sh'

    # extracted_asetup should be written to 'my_release_setup.sh' and cmd to 'container_script.sh'
    content = f'echo \"INFO: sourcing {release_setup_name} inside the container. ' \
              f'This should not run if it is a ATLAS standalone container\"'
    if is_cvmfs and release and release != 'NULL':
        content, cmd = extract_full_atlas_setup(cmd, atlas_setup)
        if not content:
            content = full_atlas_setup
        content = 'retCode=0\n' + content

    content += '\nretCode=$?'
    # add timing info (hours:minutes:seconds in UTC)
    # this is used to get a better timing info about setup
    content += '\ndate +\"%H:%M:%S %Y/%m/%d\"'  # e.g. 07:36:27 2022/06/29
    content += '\nif [ $? -ne 0 ]; then'
    content += '\n    retCode=$?'
    content += '\nfi'
    content += '\nreturn $retCode'

    logger.debug(f'command to be written to release setup file:\n\n{release_setup_name}:\n\n{content}\n')
    try:
        write_file(os.path.join(workdir, os.path.basename(release_setup_name)), content, mute=False)
    except FileHandlingFailure as exc:
        logger.warning(f'exception caught: {exc}')

    return release_setup_name, cmd.replace(';;', ';')


## DEPRECATED, remove after verification with user container job
def remove_container_string(job_params: str) -> tuple[str, str]:
    """Retrieve the container string from the job parameters.

    Args:
        job_params: job parameters.

    Returns:
        tuple[str, str]: updated job parameters, extracted container path.
    """
    pattern = r" \'?\-\-containerImage\=?\ ?([\S]+)\ ?\'?"
    compiled_pattern = re.compile(pattern)

    # remove any present ' around the option as well
    job_params = re.sub(r'\'\ \'', ' ', job_params)

    # extract the container path
    found = re.findall(compiled_pattern, job_params)
    container_path = found[0] if found else ""

    # Remove the pattern and update the job parameters
    job_params = re.sub(pattern, ' ', job_params)

    return job_params, container_path


def container_wrapper(cmd: str, workdir: str, job: JobData = None, inference_file_prepared: bool = False) -> str:
    """Prepend the given command with the singularity/apptainer execution command.

    E.g. cmd = /bin/bash hello_world.sh
    -> singularity_command = singularity exec -B <bindmountsfromcatchall> <img> /bin/bash hello_world.sh
    singularity exec -B <bindmountsfromcatchall>  /cvmfs/atlas.cern.ch/repo/images/singularity/x86_64-slc6.img <script>
    Note: if the job object is not set, then it is assumed that the middleware container is to be used.
    Note 2: if apptainer is specified in CRIC in the container type, it is assumes that the executable is called
    apptainer.

    Args:
        cmd: command to be prepended.
        workdir: explicit work directory where the command should be executed (needs to be set for Singularity).
        job: job object.
        inference_file_prepared: True only for main payload launch with a prepared inference file.

    Returns:
        str: prepended command with singularity execution command.
    """
    if job:
        queuedata = job.infosys.queuedata
    else:
        infoservice = InfoService()
        infoservice.init(os.environ.get('PILOT_SITENAME'), infosys.confinfo, infosys.extinfo)
        queuedata = infoservice.queuedata

    container_name = queuedata.container_type.get("pilot")  # resolve container name for user=pilot
    if container_name in {'singularity', 'apptainer'}:
        logger.info("singularity/apptainer has been requested")

        # Get the container options
        options = queuedata.container_options
        if options != "":
            options += ","
        else:
            options = "-B "
        options += "/cvmfs,${workdir},/home"
        logger.debug(f"using options: {options}")

        # Get the image path
        if job:
            image_path = job.imagename or get_grid_image(job.platform)
        else:
            image_path = config.Container.middleware_container

        # Does the image exist?
        if image_path:
            # Prepend it to the given command
            if inference_file_prepared:
                quote = shlex.quote(f'cd "$workdir" && test -r inference_service.json || exit 1;pwd;{cmd}')
            else:
                quote = shlex.quote(f'cd $workdir;pwd;{cmd}')
            cmd = f"export workdir={workdir}; {container_name} --verbose exec {options} {image_path} " \
                  f"/bin/bash -c {quote}"

            # for testing user containers
            # singularity_options = "-B $PWD:/data --pwd / "
            # singularity_cmd = "singularity exec " + singularity_options + image_path
            # cmd = re.sub(r'-p "([A-Za-z0-9.%/]+)"', r'-p "%s\1"' % urllib.pathname2url(singularity_cmd), cmd)
        else:
            logger.warning("singularity/apptainer options found but image does not exist")

        logger.info(f"updated command: {cmd}")

    return cmd


def create_root_container_command(workdir: str, cmd: str, script: str) -> str:
    """Create the container command for root.

    Args:
        workdir: workdir.
        cmd: command to be containerised.
        script: script content.

    Returns:
        str: container command to be executed.
    """
    command = f'cd {workdir};'
    # parse the 'open_file.sh' script
    content = get_root_container_script(cmd, script)
    script_name = 'open_file.sh'
    logger.info(f'{script_name}:\n\n{content}\n\n')
    try:
        # overwrite the 'open_file.sh' script with updated information
        status = write_file(os.path.join(workdir, script_name), content)
    except PilotException as exc:
        raise exc

    if status:
        # generate the final container command
        # a copy of the pilot's own proxy made for this container must be removed by the caller once it has finished
        x509 = os.environ.get('X509_UNIFIED_DISPATCH') or os.environ.get('X509_USER_PROXY', '')
        command += get_container_proxy_setup(x509, workdir, label='file-open')
        command += f'export ALRB_CONT_RUNPAYLOAD="source /srv/{script_name}";'
        # ALRB_CONT_VERBOSE=3 emits timestamped container startup lines (apptainer version,
        # host OS, bind-mounts, etc.) to stdout so they are captured by execute_remote_file_open
        # and appear in both open_remote_file_cmd.stdout and the pilot log.  This is essential
        # for diagnosing lsetup timeouts (pilot error 1378) at sites where container startup
        # is slow or intermittently failing.
        command += 'export ALRB_CONT_VERBOSE=3;'
        # Redirect ALRB's container temp files (startContainer.sh.XXXXXX and the
        # .alrb/container tree) into the per-job workdir by setting ALRB_CONT_CHOME.
        # ALRB bind-mounts this directory into the container automatically and
        # propagates it to nested containers, so no further action is needed.
        # Using the job workdir means the files are isolated per job and cleaned up
        # automatically when the job ends, avoiding the NFS accumulation problem
        # (117k files, 200k+ IOPS at BNL) caused by all pilots on a worker node
        # sharing the same $HOME/.alrb/container/scripts/.
        # Only set if not already defined, to respect any site-level override.
        if not os.environ.get('ALRB_CONT_CHOME'):
            command += f'export ALRB_CONT_CHOME={workdir};'
        _asetup = get_asetup(alrb=True)  # export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase;
        _asetup = fix_asetup(_asetup)
        command += _asetup
        command += 'source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh -c el9'

    logger.debug(f'container command: {command}')

    return command


def execute_remote_file_open(path: str, python_script_timeout: int) -> tuple[int, str, int]:  # noqa: C901
    """Execute the remote file open script.

    Runs ``open_remote_file_cmd.sh`` as a subprocess with merged stdout/stderr,
    reading output line-by-line in a non-blocking polling loop.  The loop
    watches for two sentinel strings emitted by ``open_file.sh``:

    * ``LSETUP_COMPLETED`` — lsetup finished; start the python-script timeout.
    * ``PYTHON_COMPLETED <ec>`` — ``open_remote_file.py`` finished; record its
      exit code and exit the loop.

    Exit codes returned:

    * 0 — success (PYTHON_COMPLETED 0 seen, or lsetup-timeout recovery succeeded).
    * 1 — general error (default; also set when the bash process exits without
      printing PYTHON_COMPLETED, i.e. the container failed to start).
    * 2 — lsetup timed out (``lsetup_timeout`` exceeded before LSETUP_COMPLETED).
    * 3 — python-script timed out (``python_script_timeout`` exceeded after
      LSETUP_COMPLETED).

    All captured output is written to ``<path-stem>.stdout`` on disk so that it
    is available in the BigPanda file browser regardless of whether it is also
    emitted to the pilot log (see ``open_remote_files()`` in ``common.py``).

    Args:
        path: path to the container wrapper script (``open_remote_file_cmd.sh``).
        python_script_timeout: seconds to allow ``open_remote_file.py`` to run
            after lsetup has completed.

    Returns:
        tuple[int, str, int]: exit code, captured stdout, lsetup wall-clock time
        in seconds (0 if lsetup never completed).
    """
    lsetup_timeout = 900  # Timeout for 'lsetup' step
    exit_code = 1
    stdout = ""

    # Start the Bash script process with merged stdout+stderr, non-blocking I/O.
    try:
        process = subprocess.Popen(["bash", path], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, bufsize=0)
        fcntl.fcntl(process.stdout.fileno(), fcntl.F_SETFL, os.O_NONBLOCK)  # Set non-blocking
    except OSError as exc:
        logger.warning(f"error starting subprocess: {exc}")
        return exit_code, "", 0

    # Derive the on-disk stdout mirror path: open_remote_file_cmd.stdout
    filename, _ = path.rsplit(".", 1)
    new_path = f"{filename}.stdout"

    start_time = time.time()        # tracks lsetup phase; reset to now when LSETUP_COMPLETED seen
    lsetup_start_time = start_time
    lsetup_completed = False        # True once LSETUP_COMPLETED sentinel is read
    lsetup_completed_at = None      # wall-clock time when LSETUP_COMPLETED was read

    with open(new_path, "w", encoding='utf-8') as file:
        while True:

            # ── lsetup phase timeout ──────────────────────────────────────────
            if not lsetup_completed and time.time() - lsetup_start_time > lsetup_timeout:
                logger.warning("timeout for 'lsetup' exceeded - killing script")
                exit_code = 2  # lsetup timeout
                process.kill()

                # Recovery: lsetup may have finished just as the timeout fired,
                # with open_remote_file.py completing successfully before the kill
                # took effect.  Check for its sentinel line in remote_open.stdout.
                workdir = os.path.dirname(path)
                remote_open_stdout = os.path.join(workdir, 'remote_open.stdout')
                sentinel = 'file remote open script has finished'
                if os.path.exists(remote_open_stdout):
                    if grep([sentinel], remote_open_stdout):
                        logger.info(
                            "lsetup timeout fired but open_remote_file.py completed successfully "
                            f"(sentinel found in {remote_open_stdout}) - recovering exit code to 0"
                        )
                        exit_code = 0
                        # lsetup_completed_at is unknown; use a conservative lower-bound so that
                        # lsetup_time is reported as >= lsetup_timeout rather than 0.
                        lsetup_completed_at = lsetup_start_time + lsetup_timeout
                    else:
                        logger.warning(
                            f"lsetup timeout fired and sentinel not found in {remote_open_stdout} "
                            "- file open likely did not complete"
                        )
                else:
                    logger.warning(
                        f"lsetup timeout fired and {remote_open_stdout} does not exist "
                        "- file open did not reach the python script"
                    )
                break

            # ── python-script phase timeout (measured from LSETUP_COMPLETED) ─
            if lsetup_completed and time.time() - lsetup_completed_at > python_script_timeout:
                logger.warning(
                    f"timeout for 'python3' subscript exceeded - killing script "
                    f"({time.time() - lsetup_completed_at:.1f}s > {python_script_timeout}s)"
                )
                exit_code = 3
                process.kill()
                break

            # ── read available output ─────────────────────────────────────────
            # select() with a 1-second timeout lets us check timeouts without
            # blocking indefinitely.  With O_NONBLOCK, readline() may return
            # None (no data yet) or b'' (EOF); both must be handled without
            # attempting .decode().
            #
            # IMPORTANT: process.poll() must NOT be used as a loop-exit condition
            # while the pipe may still have unread data.  The only reliable EOF
            # signal is readline() returning b''.  The process can exit while
            # output is still buffered in the pipe; polling before the pipe is
            # drained causes a race where sentinels (LSETUP_COMPLETED,
            # PYTHON_COMPLETED) are never read even on a successful run.
            ready, _, _ = select.select([process.stdout], [], [], 1.0)
            if ready:
                raw = process.stdout.readline()  # bytes, None, or b''
                if raw is None:
                    # Spurious readiness on a drained non-blocking pipe — skip.
                    pass
                elif raw == b'':
                    # EOF: pipe is fully drained and the process has closed stdout.
                    # If PYTHON_COMPLETED was never seen the script exited without
                    # the sentinel (container failed to start, or lsetup/script
                    # error before the python line).
                    logger.warning(
                        "bash process stdout closed without PYTHON_COMPLETED sentinel "
                        f"(process rc={process.poll()})"
                    )
                    break
                else:
                    output = raw.decode().strip()
                    file.write(output + "\n")
                    stdout += output + "\n"

                    # LSETUP_COMPLETED: lsetup finished; reset timer for python phase.
                    if output == "LSETUP_COMPLETED":
                        lsetup_completed = True
                        lsetup_completed_at = time.time()
                        start_time = lsetup_completed_at  # kept for reference; timeout uses lsetup_completed_at

                    # PYTHON_COMPLETED <ec>: open_remote_file.py finished.
                    elif "PYTHON_COMPLETED" in output:
                        match = re.search(r"\d+$", output)
                        if match:
                            exit_code = int(match.group())
                            logger.info(f"python remote open command has completed with exit code {exit_code}")
                        else:
                            logger.info("python remote open command has completed without any exit code")
                        break

            time.sleep(0.5)

    # Ensure the process is fully stopped before returning.
    if process.poll() is None:
        process.terminate()

    lsetup_time = int(lsetup_completed_at - lsetup_start_time) if lsetup_completed_at else 0

    return exit_code, stdout, lsetup_time


def execute_remote_file_open_old(path: str, python_script_timeout: int) -> tuple[int, str, int]:  # noqa: C901
    """Execute the remote file open script.

    Args:
        path: path to container script.
        python_script_timeout: timeout.

    Returns:
        tuple[int, str, int]: exit code, stdout, lsetup time.
    """
    lsetup_timeout = 600  # Timeout for 'lsetup' step
    exit_code = 1
    stdout = ""

    # Start the Bash script process with non-blocking I/O
    try:
        process = subprocess.Popen(["bash", path], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, bufsize=0)
        fcntl.fcntl(process.stdout.fileno(), fcntl.F_SETFL, os.O_NONBLOCK)  # Set non-blocking
    except OSError as e:
        logger.warning(f"error starting subprocess: {e}")
        return exit_code, "", 0

    # Split the path at the last dot
    filename, _ = path.rsplit(".", 1)

    # Create the new path with the desired suffix
    new_path = f"{filename}.stdout"

    start_time = time.time()  # Track execution start time
    lsetup_start_time = start_time
    lsetup_completed = False  # Flag to track completion of 'lsetup' process
    python_completed = False  # Flag to track completion of 'python3' process
    lsetup_completed_at = None

    with open(new_path, "w", encoding='utf-8') as file:
        while True:
            # Check for timeout (once per second)
            if time.time() - start_time > lsetup_timeout and not lsetup_completed:
                logger.warning("timeout for 'lsetup' exceeded - killing script")
                exit_code = 2  # 'lsetup' timeout
                process.kill()
                break

            # Try to read output without blocking (might return None)
            try:
                output = process.stdout.readline()  # Read bytes directly
                if output is not None:  # Check if any output is available (not None)
                    output = output.decode().strip()
                    if output:
                        file.write(output + "\n")
                        # logger.info(f'remote file open: {output}')

                    # Check for LSETUP_COMPLETED message
                    if output == "LSETUP_COMPLETED":
                        logger.info('lsetup has completed (resetting start time)')
                        lsetup_completed = True
                        lsetup_completed_at = time.time()
                        start_time = time.time()  # Reset start time for 'python3' timeout

                    # Check for LSETUP_COMPLETED message
                    if "PYTHON_COMPLETED" in output:
                        python_completed = True
                        match = re.search(r"\d+$", output)
                        if match:
                            exit_code = int(match.group())
                            logger.info(f"python remote open command has completed with exit code {exit_code}")
                        else:
                            logger.info("python remote open command has completed without any exit code")

                    stdout += output + "\n"
            except BlockingIOError:
                time.sleep(0.1)  # No output available yet, continue the loop
                continue
            except (OSError, ValueError):  # Catch potential errors from process.stdout
                #        print(f"Error reading from subprocess output: {e}")
                #        # Handle the error (e.g., log it, retry, exit)
                #        break
                time.sleep(0.1)
                continue

            # Timeout for python script after LSETUP_COMPLETED
            if lsetup_completed and ((time.time() - start_time) > python_script_timeout):
                logger.warning(f"timeout for 'python3' subscript exceeded - killing script "
                               f"({time.time()} - {start_time} > {python_script_timeout})")
                exit_code = 3  # python script timeout
                process.kill()
                break

            if python_completed:
                logger.info('aborting since python command has finished')
                return_code = process.poll()
                if return_code:
                    logger.warning(f"script execution completed with return code: {return_code}")
                    # exit_code = return_code
                break

            # Check if script has completed normally
            return_code = process.poll()
            if return_code is not None:
                pass
            #    logger.info(f"script execution completed with return code: {return_code}")
            #    exit_code = return_code
            #    break

            time.sleep(0.5)

    # Ensure process is terminated
    if process.poll() is None:
        process.terminate()

    # Check if 'lsetup' was completed
    lsetup_time = int(lsetup_completed_at - lsetup_start_time) if lsetup_completed_at else 0

    return exit_code, stdout, lsetup_time


def fix_asetup(asetup: str) -> str:
    """Make sure that the command returned by get_asetup() contains a trailing ;-sign.

    Args:
        asetup: asetup.

    Returns:
        str: updated asetup.
    """
    if asetup and not asetup.strip().endswith(';'):
        asetup += '; '

    return asetup


def create_middleware_container_command(job: JobData, cmd: str, label: str = 'stage-in', proxy: bool = True) -> str:  # noqa: C901
    """Create the container command for stage-in/out or other middleware.

    The function takes the isolated middleware command, adds bits and pieces needed for the containerisation and stores
    it in a script file. It then generates the actual command that will execute the middleware script in a
    container.

    new cmd:
      lsetup rucio davis xrootd
      old cmd
      exit $?
    write new cmd to stage[in|out].sh script
    create container command and return it

    Args:
        job: job object.
        cmd: command to be containerised.
        label: 'stage-[in|out]|setup'.
        proxy: give the container a proxy (otherwise X509_USER_PROXY is unset for it).

    Returns:
        str: container command to be executed.
    """
    command = f'cd {job.workdir};'

    # add bits and pieces for the containerisation
    middleware_container = get_middleware_container(label=label)
    content = get_middleware_container_script(middleware_container, cmd, label=label)

    # store it in setup.sh
    if label == 'stage-in':
        script_name = 'stagein.sh'
    elif label == 'stage-out':
        script_name = 'stageout.sh'
    else:
        script_name = 'general.sh'

    # for setup container
    container_script_name = 'container_script.sh'
    try:
        logger.debug(f'command to be written to container setup file \n\n{script_name}:\n\n{content}\n')
        status = write_file(os.path.join(job.workdir, script_name), content)
        if status:
            content = 'echo \"Done\"'
            logger.debug(f'command to be written to container command file \n\n{container_script_name}:\n\n{content}\n')
            status = write_file(os.path.join(job.workdir, container_script_name), content)
    except PilotException as exc:
        raise exc

    if status:
        # generate the final container command
        if proxy:
            # a copy of the pilot's own proxy made for this container must be removed by the caller once it has finished
            command += get_container_proxy_setup(os.environ.get('X509_USER_PROXY', ''), job.workdir, label=label)
        else:
            # without this, ALRB would still copy the proxy inherited from the pilot's environment into the container
            command += 'unset X509_USER_PROXY;'
        if label != 'setup':  # only for stage-in/out; for setup verification, use -s .. -r .. below
            command += f'export ALRB_CONT_RUNPAYLOAD="source /srv/{script_name}";'
            if 'ALRB_CONT_UNPACKEDDIR' in os.environ:
                command += f"export ALRB_CONT_UNPACKEDDIR={os.environ.get('ALRB_CONT_UNPACKEDDIR')};"
        # Redirect ALRB's container temp files into the per-job workdir via
        # ALRB_CONT_CHOME.  See create_root_container_command for full rationale.
        # NOTE: setting export HOME={workdir} was attempted here and found to break
        # all sites (atlasLocalSetup.sh validates the HOME directory structure and
        # exits rc=64 when HOME is a bare job workdir).  ALRB_CONT_CHOME is the
        # correct mechanism; it redirects only the ALRB temp files without touching HOME.
        # Only set if not already defined, to respect any site-level override.
        if not os.environ.get('ALRB_CONT_CHOME'):
            command += f'export ALRB_CONT_CHOME={job.workdir};'
        command += fix_asetup(get_asetup(alrb=True))  # export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase;
        if label == 'setup':
            # set the platform info
            command += f'export thePlatform="{job.platform}";'
        command += f'source ${{ATLAS_LOCAL_ROOT_BASE}}/user/atlasLocalSetup.sh -c '  # noqa: F541. pylint: disable=W1309
        if middleware_container:
            command += f'{middleware_container}'
        elif label in {'stage-in', 'stage-out'}:
            command += 'el9 '
        if label == 'setup':
            command += f' -s /srv/{script_name} -r /srv/{container_script_name}'
        else:
            command += ' ' + get_container_options(job.infosys.queuedata.container_options, workdir=job.workdir)
        command = command.replace('  ', ' ')

    logger.debug(f'container command: {command}')

    return command


def get_root_container_script(cmd: str, script: str) -> str:
    """Return the content of the root container script.

    Args:
        cmd: root command.
        script: script content.

    Returns:
        str: script content.
    """
    # content = f'date\nexport XRD_LOGLEVEL=Debug\nlsetup \'root pilot-default\'\ndate\nstdbuf -oL bash -c \"python3 {cmd}\"\nexit $?'
    return script.replace('REPLACE_ME_FOR_CMD', cmd)


def get_middleware_container_script(middleware_container: str, cmd: str, asetup: bool = False, label: str = '') -> str:
    """Return the content of the middleware container script.

    If asetup is True, atlasLocalSetup will be added to the command.

    Args:
        middleware_container: container image.
        cmd: isolated stage-in/out command.
        asetup: optional True/False.
        label: optional label.

    Returns:
        str: script content.
    """
    sitename = f"export PILOT_RUCIO_SITENAME={os.environ.get('PILOT_RUCIO_SITENAME')}; "
    if label == 'setup':
        # source $AtlasSetup/scripts/asetup.sh AtlasOffline,21.0.16,notest --platform x86_64-slc6-gcc49-opt --makeflags='$MAKEFLAGS'
        content = cmd[cmd.find('source $AtlasSetup'):]
    elif 'rucio' in middleware_container:
        content = sitename
        #content += f'export ATLAS_LOCAL_ROOT_BASE={get_file_system_root_path()}/atlas.cern.ch/repo/ATLASLocalRootBase; '
        #content += "alias setupATLAS=\'source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh\'; "
        #content += "setupATLAS -3; "
        rucio_version = get_rucio_client_version()
        if rucio_version:
            content += f'export ATLAS_LOCAL_RUCIOCLIENTS_VERSION={rucio_version}; '
        content += f'lsetup "python pilot-default";python3 {cmd} '
    else:
        content = 'export ALRB_LOCAL_PY3=YES; '
        if asetup:  # export ATLAS_LOCAL_ROOT_BASE=/cvmfs/..;source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh --quiet;
            _asetup = get_asetup(asetup=False)
            _asetup = fix_asetup(_asetup)
            content += _asetup
        if label in {'stage-in', 'stage-out'}:
            content += sitename + 'lsetup rucio davix xrootd; '
            content += f'python3 {cmd} '
        else:
            content += cmd
    if not asetup:
        content += '\nexit $?'

    logger.debug(f'middleware container content:\n{content}')

    return content


def get_middleware_container(label: str = None) -> str:
    """Return the middleware container.

    Args:
        label: label.

    Returns:
        str: path.
    """
    if label and label == 'general':
        return 'el9'  #'CentOS7'

    if label == 'setup':
        path = '$thePlatform'
    elif 'ALRB_CONT_UNPACKEDDIR' in os.environ:
        path = config.Container.middleware_container_no_path
    else:
        path = config.Container.middleware_container
        if path.startswith('/') and not os.path.exists(path):
            logger.warning(f'requested middleware container path does not exist: {path} (switching to default value)')
            path = 'el9'  #'CentOS7'

    if not path:
        path = 'el9'  #'CentOS7'  # default value
    logger.info(f'using image: {path} for middleware container')

    return path


def has_docker_pattern(line: str, pattern: str = None) -> bool:
    """Check if the given line contains a docker pattern.

    Args:
        line: panda secret.
        pattern: regular expression pattern.

    Returns:
        bool: True or False.
    """
    found = False

    if line:
        # if no given pattern, look for a general docker registry URL
        url_pattern = get_url_pattern() if not pattern else pattern
        match = re.search(url_pattern, line)
        if match:
            logger.warning('the given line contains a docker token')
            found = True

    return found


def get_docker_pattern() -> str:
    """Return the docker login URL pattern for secret verification.

    Examples:
     docker login <registry URL> -u <username> -p <token>
     apptainer remote login -u <username> -p <lxplus password> <registry URL>

    Returns:
        str: pattern.
    """
    return (
        # fr"docker\ login\ {get_url_pattern()}\ \-u\ \S+\ \-p\ \S+;"
        fr"apptainer\ remote\ login\ \-u\ \S+\ \-p\ \S+\ {get_url_pattern()};"
    )


def get_url_pattern() -> str:
    """Return the URL pattern for secret verification.

    Returns:
        str: pattern.
    """
    return (
        r"docker?:\\/\\/(?:www\\.)?[-a-zA-Z0-9@:%._\\+~#=]{1,256}\\."
        r"[a-zA-Z0-9()]{1,6}\\b(?:[-a-zA-Z0-9()@:%_\\+.~#?&\\/=]*)"
    )


def verify_container_script(path: str) -> None:
    """Remove any sensitive token info from the container_script.sh if present.

    Args:
        path: path to container script.
    """
    if os.path.exists(path):
        url_pattern = r'docker\ login'  # docker login <registry> -u <username> -p <token>
        lines = grep([url_pattern], path)
        if lines:
            has_token = has_docker_pattern(lines[0], pattern=url_pattern)
            if has_token:
                logger.warning(f'found sensitive token information in {path} - removing file')
                remove(path)
            else:
                logger.debug(f'no sensitive information in {path}')
        else:
            logger.debug(f'no sensitive information in {path}')
