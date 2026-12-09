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
# - Alexey Anisenkov, anisyonk@cern.ch, 2018
# - Paul Nilsson, paul.nilsson@cern.ch, 2019-2024

"""
Info Service module.

The implmemtation of high-level Info Service module,
which includes a set of low-level information providers to aggregate, prioritize (overwrite),
hide dependency to external storages and expose (queue, site, storage, etc) details
in a unified structured way via provided high-level API.

:author: Alexey Anisenkov
:contact: anisyonk@cern.ch
:date: January 2018
"""

import inspect
import logging
import shlex
import traceback
from copy import deepcopy
from typing import Any

from pilot.common.exception import PilotException, NotDefined, QueuedataFailure
from .configinfo import PilotConfigProvider
from .extinfo import ExtInfoProvider
# from .jobinfo import JobInfoProvider
from .dataloader import merge_dict_data
from .queuedata import QueueData
from .storagedata import StorageData

logger = logging.getLogger(__name__)


def _catchall_enables_iaas_validation(catchall: Any) -> bool:
    """Recognize a standalone iaas_validation entry in the comma-separated PQ catchall."""
    if not isinstance(catchall, str) or not catchall:
        return False
    # Respect quoted values such as singularity_options containing commas.
    lexer = shlex.shlex(catchall, posix=True)
    lexer.whitespace = ','
    lexer.whitespace_split = True
    lexer.commenters = ''
    try:
        entries = list(lexer)
    except ValueError:
        logger.warning('malformed PQ catchall; IaaS validation disabled')
        return False
    return any(entry.strip() == 'iaas_validation' for entry in entries)


def _log_iaas_snapshot(pandaqueue: str, queue: Any, validation: bool) -> None:
    """Report effective external IaaS metadata without dumping catchall or service values."""
    record = queue if isinstance(queue, dict) else {}
    catchall = record.get('catchall')
    services = record.get('inference')
    logger.info('IaaS worker snapshot: queue=%s source=external-provider (before overrides) '
                'record_present=%s catchall_present=%s catchall_is_string=%s catchall_nonempty=%s '
                'iaas_validation=%s inference_present=%s inference_entries=%s',
                pandaqueue, isinstance(queue, dict), 'catchall' in record, isinstance(catchall, str),
                isinstance(catchall, str) and bool(catchall.strip()), validation, 'inference' in record,
                len(services) if isinstance(services, list) else 'not-a-list-or-absent')


class InfoService:
    """High-level Information Service."""

    cache_time = 60  # default cache time in seconds

    # add instruction to pyling to prevent it from giving the wrong error message. require_init() is a method decorator
    # and not a class method. pylint will otherwise suggest to add self as first argument to the method.
    # pylint: disable=no-self-argument
    def require_init(func: Any) -> Any:  # noqa
        """Check if object is initialized.

        Method decorator.

        Args:
            func: function to decorate.

        Returns:
            Any: decorated function.
        """
        key = 'pandaqueue'

        # pylint: disable=not-callable
        def inner(self, *args: Any, **kwargs: Any) -> Any:
            """Inner function.

            Args:
                args: arguments.
                kwargs: keyword arguments.

            Returns:
                Any: decorated function.

            Raises:
                PilotException: in case of error.
            """
            if getattr(self, key, None) is None:
                # pylint: disable=no-member
                raise PilotException(f"failed to call {func.__name__}(): InfoService instance is not initialized. "
                                     f"Call init() first!")

            return func(self, *args, **kwargs)

        return inner

    def __init__(self):
        """Init class instance."""
        self.pandaqueue = None
        self._iaas_validation = False
        self._inference_metadata = {}  # external queue snapshot, never populated by job overrides
        self.queuedata = None   ## cache instance of QueueData for PandaQueue settings
        self.queues_info = {}    ## cache of QueueData objects for PandaQueue settings
        self.storages_info = {}   ## cache of QueueData objects for DDMEndpoint settings
        #self.sites_info = {}     ## cache for Site settings
        self.confinfo = None   ## by default (when non initalized) ignore overwrites/settings from Config
        self.jobinfo = None    ## by default (when non initalized) ignore overwrites/settings from Job
        self.extinfo = ExtInfoProvider(cache_time=self.cache_time)
        self.storage_id2ddmendpoint = {}
        self.ddmendpoint2storage_id = {}

    def init(self, pandaqueue: str, confinfo: Any = None, extinfo: Any = None, jobinfo: Any = None) -> None:
        """Initialize InfoService instance.

        Args:
            pandaqueue: name of PandaQueue.
            confinfo: PilotConfigProvider instance.
            extinfo: ExtInfoProvider instance.
            jobinfo: JobInfoProvider instance.

        Raises:
            PilotException: in case of error.
        """
        self.confinfo = confinfo or PilotConfigProvider()
        self.jobinfo = jobinfo  # or JobInfoProvider()
        self.extinfo = extinfo or ExtInfoProvider(cache_time=self.cache_time)
        self.pandaqueue = pandaqueue
        self._iaas_validation = False
        self._inference_metadata = {}

        if not self.pandaqueue:
            raise PilotException('failed to initialize InfoService: panda queue name is not set')

        self.queues_info = {}     ##  reset cache data
        self.storages_info = {}   ##  reset cache data
        #self.sites_info = {}     ##  reset cache data

        try:
            self.queuedata = self.resolve_queuedata(self.pandaqueue)
        except PilotException as exc:
            logger.warning(f"failed to resolve queuedata for queue={self.pandaqueue}, error={exc}")
            raise exc
        if not self.queuedata or not self.queuedata.name:
            raise QueuedataFailure(f"failed to resolve queuedata for queue={self.pandaqueue}, wrong PandaQueue name?")

        self.resolve_storage_data()  ## prefetch details for all storages

    @classmethod
    def whoami(cls) -> str:
        """Return current function name being executed.

        Returns:
            str: current function name.
        """
        return inspect.stack()[1][3]

    @classmethod
    def _resolve_data(cls, fname: Any, providers: Any = None, args: list = None, kwargs: dict = None, merge: bool = False, on_result: Any = None) -> Any:
        """Resolve data by calling function `fname` of passed provider objects.

        Iterate over `providers`, merge data from all providers if merge is True,
        (consider 1st success result from prioritized list if `merge` mode is False)
        and resolve data by execution function `fname` with passed arguments `args` and `kwargs`

        Args:
            fname: name of function to be called.
            providers: list or tuple of provider objects.
            args: list of arguments to be passed to function.
            kwargs: list of keyword arguments to be passed to function.
            merge: if True then merge data from all providers.
            on_result: optional observer of a provider result before merging.

        Returns:
            Any: the result of first successful execution will be returned.
        """
        if providers is None:
            providers = []
        if args is None:
            args = []
        if kwargs is None:
            kwargs = {}
        ret = None
        if merge:
            providers = list(providers)
            providers.reverse()
        for provider in providers:
            fcall = getattr(provider, fname, None)
            if callable(fcall):
                try:
                    r = fcall(*(args or []), **(kwargs or {}))
                    if on_result is not None:
                        on_result(provider, r)
                    if not merge:
                        return r
                    ret = merge_dict_data(ret or {}, r or {})
                # pylint: disable=broad-except
                except Exception as exc:
                    logger.warning(f"failed to resolve data ({fcall.__name__}) from provider={provider} .. skipped, error={exc}")
                    logger.warning(traceback.format_exc())

        return ret

    @require_init
    def resolve_queuedata(self, pandaqueue: str) -> Any:  ## high level API
        """Resolve final full queue data details.

        Args:
            pandaqueue: name of PandaQueue.

        Returns:
            Any: `QueueData` object or None if it does not exist.
        """
        cache = self.queues_info

        if pandaqueue not in cache:  # not found in cache: do load and initialize data
            # Capture only the external provider response on the worker-level InfoService.
            # Job-specific instances must never establish the inference trust boundary.
            external_record = None

            def capture_external(provider: Any, result: Any) -> None:
                nonlocal external_record
                if self.jobinfo is None and pandaqueue == self.pandaqueue and provider is self.extinfo and isinstance(result, dict):
                    queue = result.get(pandaqueue)
                    if isinstance(queue, dict):
                        external_record = queue
                        self._iaas_validation = _catchall_enables_iaas_validation(queue.get('catchall'))
                        if 'inference' in queue:
                            self._inference_metadata = {'inference': deepcopy(queue['inference'])}

            # the order of providers makes the priority
            r = self._resolve_data(self.whoami(), providers=(self.confinfo, self.jobinfo, self.extinfo), args=[pandaqueue],
                                   kwargs={'schedconf_priority': self.resolve_schedconf_sources()},
                                   merge=True, on_result=capture_external)
            if self.jobinfo is None and pandaqueue == self.pandaqueue:
                _log_iaas_snapshot(pandaqueue, external_record, self._iaas_validation)
            queuedata = r.get(pandaqueue)
            if queuedata:
                cache[pandaqueue] = QueueData(queuedata)

        return cache.get(pandaqueue)

    @property
    def iaas_validation(self) -> bool:
        """Return the external worker PQ validation policy, not job or merged queue settings."""
        return self._iaas_validation

    def get_inference_metadata(self, pandaqueue: str) -> dict:
        """Return a defensive copy of the worker's external inference association.

        Only the initialized worker queue is eligible; do not resolve another queue
        or consult a job-specific provider for this security-sensitive association.
        """
        if self.jobinfo is not None or not self.pandaqueue or pandaqueue != self.pandaqueue:
            raise ValueError('inference metadata requires the initialized worker queue')
        return deepcopy(self._inference_metadata)

    #@require_init
    def resolve_storage_data(self, ddmendpoints: list = None) -> dict:  ## high level API
        """Resolve final full storage data details.

        Args:
            ddmendpoints: list of DDMEndpoint names.

        Returns:
            dict: dictionary of DDMEndpoint settings by DDMEndpoint name as a key.

        Raises:
            PilotException: in case of error.
        """
        if ddmendpoints is None:
            ddmendpoints = []
        if isinstance(ddmendpoints, str):
            ddmendpoints = [ddmendpoints]

        cache = self.storages_info

        miss_objs = set(ddmendpoints) - set(cache)
        if not ddmendpoints or miss_objs:  # not found in cache: do load and initialize data
            # the order of providers makes the priority
            r = self._resolve_data(self.whoami(), providers=(self.confinfo, self.jobinfo, self.extinfo),
                                   args=[miss_objs], merge=True)
            if ddmendpoints:
                not_resolved = set(ddmendpoints) - set(r)
                if not_resolved:
                    raise PilotException(f"internal error: Failed to load storage details for ddms={sorted(not_resolved)}")
            for ddm in r:
                cache[ddm] = StorageData(r[ddm])

        return cache

    @require_init
    def resolve_schedconf_sources(self) -> Any:  ## high level API
        """Resolve prioritized list of source names for Schedconfig data load.

        Consider first the config settings of pilot instance (via `confinfo`)
        and then Job specific settings (via `jobinfo` instance),
        and failover to default value (LOCAL, CVMFS, AGIS, PANDA).

        Returns:
            Any: list of source names.
        """
        defval = ['LOCAL', 'CVMFS', 'CRIC', 'PANDA']

        # look up priority order: either from job, local config or hardcoded in the logic
        return self._resolve_data(self.whoami(), providers=(self.confinfo, self.jobinfo)) or defval

    #@require_init
    #def resolve_field_value(self, name): ## high level API
    #
    #    """
    #        Return the value from the given schedconfig field
    #
    #        :param field: schedconfig field (string, e.g. catchall)
    #        :return: schedconfig field value (string)
    #    """
    #
    #    # look up priority order: either from job, local config, extinfo provider
    #    return self._resolve_data(self.whoami(), providers=(self.confinfo, self.jobinfo, self.extinfo), args=[name])

    def resolve_ddmendpoint_storageid(self, ddmendpoint: list = None) -> None:
        """Resolve the map between ddmendpoint and storage_id.

        Args:
            ddmendpoint: ddmendpoint name.
        """
        if ddmendpoint is None:
            ddmendpoint = []
        if not ddmendpoint or ddmendpoint not in self.ddmendpoint2storage_id:
            storages = self.resolve_storage_data(ddmendpoint)
            for storage_name, storage in storages.items():
                storage_id = storage.pk
                self.ddmendpoint2storage_id[storage_name] = storage_id
                self.storage_id2ddmendpoint[storage_id] = storage_name
                if storage.resource:
                    bucket_id = storage.resource.get('bucket_id', None)
                    if bucket_id:
                        self.storage_id2ddmendpoint[bucket_id] = storage_name

    def get_storage_id(self, ddmendpoint: str) -> int:
        """Return the storage_id of a ddmendpoint.

        Args:
            ddmendpoint: ddmendpoint name.

        Returns:
            int: storage_id of the ddmendpoint.

        Raises:
            NotDefined: when storage_id is not defined.
        """
        if ddmendpoint not in self.ddmendpoint2storage_id:
            self.resolve_ddmendpoint_storageid(ddmendpoint)

        if ddmendpoint in self.ddmendpoint2storage_id:
            storage_id = self.ddmendpoint2storage_id[ddmendpoint]
            logger.info(f"found storage id for ddmendpoint({ddmendpoint}): {storage_id}")
            return storage_id

        raise NotDefined(f"cannot find the storage id for ddmendpoint: {ddmendpoint}")

    def get_ddmendpoint(self, storage_id: int) -> str:
        """Return the ddmendpoint name from a storage id.

        Args:
            storage_id: storage_id.

        Returns:
            str: ddmendpoint name.

        Raises:
            NotDefined: when ddmendpoint is not defined for the given storage id.
        """
        storage_id = int(storage_id)
        if storage_id not in self.storage_id2ddmendpoint:
            self.resolve_ddmendpoint_storageid()

        if storage_id in self.storage_id2ddmendpoint:
            ddmendpoint = self.storage_id2ddmendpoint[storage_id]
            logger.info(f"found ddmendpoint for storage id({storage_id}): {ddmendpoint}")
            return ddmendpoint

        self.resolve_storage_data()
        raise NotDefined(f"cannot find ddmendpoint for storage id: {storage_id}")
