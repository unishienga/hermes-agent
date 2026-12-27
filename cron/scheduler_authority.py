"""Transport-only cron execution; output/delivery remain with the firing scheduler."""
import asyncio
import hashlib
import json
import logging
import uuid
from typing import Any

logger = logging.getLogger(__name__)


class CronExecutionUnknown(RuntimeError):
    """The owner may have accepted this fire; never book it as failed or re-fire."""

# A headless tick dials the owner to submit its admission. The dial is cheap and idempotent while it
# has not completed, so it is retried; the owner's loop can be blocked for several seconds by a write
# lock storm or a slow adapter connect, and one lost dial used to pause the job and page the operator
# for a fire the owner never saw. The budget stays small: 1 s + 3 s of backoff over 3 attempts.
_ADMISSION_DIAL_ATTEMPTS = 3
_ADMISSION_DIAL_BACKOFF_S = 1.0
_ADMISSION_DIAL_MAX_BACKOFF_S = 3.0

# A status poll that outruns one RPC budget is retried on the same admission (see observe): the
# owner's loop can be blocked for longer than the 30 s default. Past this many consecutive silent
# polls (~10 min at the default budget) the wait is abandoned as unverified for reconcile.
_STATUS_POLLS_WITHOUT_ANSWER = 20

# The owner that a worker observes can be RESTARTED mid-fire (a forced restart, the liveness
# watchdog). Its socket dies with GatewayClientError, but the receipt is already on disk and the
# SAME admission is observable on the next owner, so a dead socket after the receipt is not a
# verdict on the run: re-dial and keep observing, never re-submit. Past this window (or on a
# returned owner refusal) the fire is abandoned as unverified for reconcile, never booked failed.
_RECONNECT_WINDOW_S = 600.0
_RECONNECT_BACKOFF_S = 1.0
_RECONNECT_MAX_BACKOFF_S = 10.0


def job_executes_in_gateway(job: dict) -> bool:
    """Whether *job*'s work runs inside the gateway process via ``run_canonical_job``.

    Only script-only jobs (``no_agent=True``) execute inside an external worker process; every
    other job submits its turn back to the gateway over RPC, so a gateway restart ends the fire
    even when the observing worker owns its own transient systemd scope.
    """
    return not bool(job.get("no_agent"))


def external_worker_is_restart_safe(job: dict, dispatch_mode: str) -> bool:
    """True only when the worker owns its own scope AND executes *job* outside the gateway."""
    return dispatch_mode == "scoped" and not job_executes_in_gateway(job)


def external_worker_work_label(job: dict) -> str:
    """Log description of where an external worker's job actually executes."""
    return "gateway (a restart ends this fire)" if job_executes_in_gateway(job) else "worker"


def journal_path(job_id, request_id):
    from hermes_constants import get_hermes_home
    key = hashlib.sha256(json.dumps([job_id, request_id]).encode()).hexdigest()
    return get_hermes_home() / 'cron' / 'admissions' / (key + '.json')


def _pause_identity(paused):
    """The exact pause this recovery uncertainty caused, so only that pause is ever lifted."""
    return {'paused_at': paused.get('paused_at'), 'reason': paused.get('paused_reason')} if paused else True


def replayable_completions(job_id, completions):
    """The recorded completion ids whose admission journal still exists: only journal recovery
    can replay a completion into ``mark_job_run``, so an id without one is a dead tombstone."""
    return [eid for eid in completions or () if journal_path(job_id, eid).exists()]


def pause_for_unknown(job_id, execution_id, reason):
    """The firer pauses the job for this fire's unverified admission and records that exact pause
    on the fire's journal, so the receipt that later proves the run terminal can lift it."""
    from cron.jobs import pause_job
    from utils import atomic_json_write
    paused = pause_job(job_id, reason=reason)
    journal = journal_path(job_id, execution_id)
    if paused and journal.exists():
        record = json.loads(journal.read_text(encoding='utf-8-sig'))
        record['pause_recorded'] = _pause_identity(paused)
        atomic_json_write(journal, record, mode=0o600, fsync_dir=True)


def _lift_pause(job_id, pause):
    """A verified terminal receipt resolved the uncertainty that paused the schedule: resume it iff
    the job is still held by exactly that pause (an operator's own pause/resume is never touched)."""
    from cron.jobs import get_job, resume_job
    job = get_job(job_id) if isinstance(pause, dict) else None
    if (job is not None and job.get('state') == 'paused'
            and (job.get('paused_at'), job.get('paused_reason')) == (pause['paused_at'], pause['reason'])):
        try:
            resume_job(job_id)
        except ValueError:  # a one-shot whose instant has passed stays paused for the operator
            pass


def run_canonical_job(job, *, extra_prompt=None, cancel_event=None, execution_id=None, pregate=None, booked=None):
    """Admit and observe one agent fire.

    ``pregate()`` -> ``(early_result, prepared)``: the firer's gates (cron/scheduler_pregate.py), run
    only for a fresh identity and only once the owner receiving this submission affirms it consumes
    forwarded output (in-process owner, or ``consumes_prepared`` on this connection's ``recover``).
    An early result returns with nothing admitted; ``prepared`` rides the journal record, outside
    params. ``booked``: the result a finished ledger identity already booked; such an identity is
    only observed (its existing admission) and never submitted again."""
    from gateway.session_cron import owner_for_home, operation
    from hermes_cli.gateway_client import connect_gateway
    from hermes_constants import get_hermes_home
    from storage_user_copy import error_type_name
    from utils import atomic_json_write

    request_id = execution_id or job.get('execution_id')
    if not request_id:
        request_id = job['execution_id'] = uuid.uuid4().hex
    params = {'job_id': job['id'], 'request_id': request_id,
              'extra_prompt': extra_prompt}
    root = get_hermes_home() / 'cron' / 'admissions'
    journal = journal_path(params['job_id'], params['request_id'])
    record: dict[str, Any] = {'params': params, 'receipt': None}
    if journal.exists():
        record = json.loads(journal.read_text(encoding='utf-8-sig'))
        if record['params'] != params:
            raise CronExecutionUnknown('cron admission identity conflict')
    attempted = journal.exists()
    owner = owner_for_home(get_hermes_home())

    def write_journal():
        root.mkdir(parents=True, exist_ok=True)
        atomic_json_write(journal, record, mode=0o600, fsync_dir=True)

    async def save():
        # ``observe`` runs on the owner loop when this process owns the profile: the fsynced journal
        # write (file and directory) waits in a worker, and still completes before the next step.
        await asyncio.to_thread(write_journal)

    def gate(prepared_now):
        early, prepared = prepared_now
        if early is None:
            record['prepared'] = prepared
        return early

    async def observe(call):
        connections = {'stack': None}
        try:
            return await observe_inner(call, connections)
        finally:
            stack, connections['stack'] = connections['stack'], None
            if stack is not None:
                await stack.aclose()

    async def observe_inner(call, connections):
        nonlocal attempted
        from contextlib import AsyncExitStack
        from hermes_cli.gateway_client import GatewayClientError, GatewayRPCError
        if booked is not None:
            state = await call('recover', params)
            if state['status'] == 'missing':
                return tuple(record.get('refusal') or booked)
            receipt = {'session_id': state['session_id'], 'admission_id': state['admission_id']}
        else:
            attempted = True
            await save()
            try:
                receipt = await call('submit', params)
            except Exception as exc:
                # A returned owner exception is definite; a transport disconnect is not. Even an
                # owner error after commit must retain the admitted identity, so verify its absence.
                if owner is not None or isinstance(exc, GatewayRPCError):
                    state = await call('recover', params)
                    if state['status'] == 'missing':
                        error = f'{error_type_name(exc)}: {exc}'
                        result = [False, f'# Cron Job: {job["id"]} (FAILED)\n\n{error}\n', '', error]
                        record['refusal'] = result
                        record['job'] = dict(job)
                        await save()
                        return tuple(result)
                    if state['status'] not in {'queued', 'started', 'terminal'}:
                        raise
                    # Admitted before the answer was lost: observe it through the recovered receipt.
                    receipt = {'session_id': state['session_id'], 'admission_id': state['admission_id']}
                else:
                    raise
            record['receipt'] = receipt
            await save()
        reconnect_deadline = None
        reconnect_delay = _RECONNECT_BACKOFF_S

        async def close_reconnect():
            stack, connections['stack'] = connections['stack'], None
            if stack is not None:
                await stack.aclose()

        async def reattach(exc):
            """Transport loss after the receipt was written: re-dial the gateway owner and keep
            observing the SAME admission. The in-process owner path and a returned owner refusal
            (``GatewayRPCError``) stay verdicts; only a dead gateway socket is re-dialled, and only
            while the reconnect window is open (closed, the fire stays unverified for reconcile)."""
            nonlocal call, reconnect_deadline, reconnect_delay
            if owner is not None or isinstance(exc, GatewayRPCError):
                raise exc
            loop = asyncio.get_running_loop()
            if reconnect_deadline is None:
                reconnect_deadline = loop.time() + _RECONNECT_WINDOW_S
                logger.warning('Cron %s: owner socket lost while observing execution %s (%s); '
                               're-dialling the same receipt', job['id'], request_id, exc)
            while True:
                if loop.time() >= reconnect_deadline:
                    raise exc
                await close_reconnect()
                stack = AsyncExitStack()
                try:
                    client = await stack.enter_async_context(connect_gateway())
                except GatewayClientError:
                    await stack.aclose()
                    await asyncio.sleep(reconnect_delay)
                    reconnect_delay = min(reconnect_delay * 2, _RECONNECT_MAX_BACKOFF_S)
                    continue
                connections['stack'] = stack
                call = lambda op, data, _client=client: _client.rpc('cron.' + op, **data)
                reconnect_delay = _RECONNECT_BACKOFF_S
                logger.info('Cron %s: reattached to the gateway owner; still observing execution %s',
                            job['id'], request_id)
                return

        delay, progress = .1, None
        silent_polls = 0
        while True:
            if cancel_event is not None and cancel_event.is_set():
                try:
                    await call('cancel', receipt)
                except GatewayClientError as exc:
                    await reattach(exc)
            try:
                state = await call('status', receipt)
            except GatewayClientError as exc:
                # The owner socket died (a gateway restart). The receipt is on disk and the poll
                # is idempotent, so re-dial and keep observing the SAME admission rather than
                # abandoning the fire as unverified while the next owner can still settle it.
                await reattach(exc)
                continue
            except TimeoutError:
                # The poll is idempotent and the admission is already on disk, so an answer that
                # outran the default RPC budget is not a verdict on the run: the owner's loop can
                # be blocked by a write-lock storm or a slow adapter connect (measured: a
                # ``cron.status`` answered 31 s after it was asked). Keep observing this receipt
                # while the socket is alive; only a bounded run of silent polls is abandoned, and
                # an unanswered fire stays unverified for reconcile, never booked failed.
                # A dead socket raises GatewayClientError, which is re-dialled above.
                silent_polls += 1
                if silent_polls > _STATUS_POLLS_WITHOUT_ANSWER:
                    raise
                await asyncio.sleep(min(delay, 2.0))
                delay = min(delay * 2, 2.0)
                continue
            silent_polls = 0
            if state.get('progress_at') not in (None, progress):
                # The owner's agent is still working: refresh OUR ledger row (the owner's stamp is
                # fenced to the row's owner), once per owner stamp, so the stale-claim sweep measures
                # the run's silence. A wedged owner stops stamping and the sweep still fires.
                from cron.executions import touch_execution_progress
                progress = state['progress_at']
                await asyncio.to_thread(touch_execution_progress, request_id)
            if state['status'] == 'terminal':
                job.update(state.get('job_flags') or {})
                # The run's own session holds its answer; delivery names it (see _deliver_result).
                job['_run_session_id'] = receipt.get('session_id')
                return tuple(state['result'])
            if state['status'] == 'unknown':
                raise CronExecutionUnknown('unknown_execution: cron admission was not replayed')
            await asyncio.sleep(delay)
            delay = min(delay * 2, 2.0)

    async def remote():
        # A recorded admission is the only evidence that this fire was attempted, so a transport blip
        # on its dial (the owner's loop busy with a write lock storm or a slow adapter connect) must
        # not be promoted to ``CronExecutionUnknown``: that pauses the schedule and pages the operator
        # for a fire the owner never saw. Retry the DIAL only, and only for a fire whose journal
        # already exists -- a fresh fire keeps its single-dial refusal so the next tick owns the retry.
        # Once the socket is up ``observe`` owns the attempt exactly as before, so no submit is ever
        # issued twice.
        from contextlib import AsyncExitStack
        from hermes_cli.gateway_client import GatewayClientError
        attempts = _ADMISSION_DIAL_ATTEMPTS if journal.exists() else 1
        delay = _ADMISSION_DIAL_BACKOFF_S
        for attempt in range(1, attempts + 1):
            stack = AsyncExitStack()
            try:
                client = await stack.enter_async_context(connect_gateway())
            except GatewayClientError:
                await stack.aclose()
                if attempt == attempts:
                    raise
                await asyncio.sleep(delay)
                delay = min(delay * 2, _ADMISSION_DIAL_MAX_BACKOFF_S)
                continue
            async with stack:
                async def call(op, data):
                    return await client.rpc('cron.' + op, **data)
                if pregate is not None and not attempted and booked is None:
                    # Negotiated on the connection that will receive the submission: an owner that does
                    # not affirm it reads forwarded output would run the gates again, so it gets none.
                    # A fresh nonce in a marker beside this journal; an owner that echoes it reads this journal.
                    marker, nonce = journal.with_suffix('.pregate'), uuid.uuid4().hex
                    marker.parent.mkdir(parents=True, exist_ok=True)
                    marker.write_text(nonce, encoding='utf-8')
                    try:
                        probe = await call('recover', params)
                    finally:
                        marker.unlink(missing_ok=True)
                    if probe.get('status') == 'missing' and probe.get('consumes_prepared') == nonce:
                        early = gate(await asyncio.to_thread(pregate))
                        if early is not None:
                            return tuple(early)
                return await observe(call)

    try:
        if owner is not None:
            authority, loop = owner
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if current is loop:
                raise RuntimeError('cron synchronous execution must run off the owner event loop')
            if pregate is not None and not attempted and booked is None:
                early = gate(pregate())  # this process's own owner reads forwarded output
                if early is not None:
                    return tuple(early)
            return asyncio.run_coroutine_threadsafe(
                observe(lambda op, data: operation(authority, op, data)), loop).result()
        return asyncio.run(remote())
    except Exception as exc:
        if attempted:
            raise CronExecutionUnknown(f'Cron execution unverified; reconcile {journal}: {exc}') from exc
        error = f'{error_type_name(exc)}: {exc}'
        return False, f'# Cron Job: {job["id"]} (FAILED)\n\n{error}\n', '', error

def _retire_deleted_job(state, params, journal):
    """Retire the admission of a job deleted before its receipt was recovered, publishing nothing.

    The live tail refuses a deleted job's output and delivery through its fire-claim fence, and
    lets them through only for a run that removed its own record (``self_removal_delivery_allowed``,
    a marker local to that run). Recovery fences on no claim and is never that run, so a missing
    record means the operator deleted the job: saving would re-create the output directory
    ``remove_job`` deleted and delivering would announce a job that no longer exists."""
    from cron.executions import recover_receipted_execution
    from cron.jobs import get_job
    if state['status'] not in {'missing', 'terminal'} or get_job(params['job_id']) is not None:
        return False
    if state['status'] == 'terminal':
        recover_receipted_execution(params['request_id'], params['job_id'], success=False,
                                    error='Cron job removed before its result was recovered')
    journal.unlink(missing_ok=True)
    return True


def reconcile_pending(*, allow_connect=True):
    """Observe prepared fires; never submit missing or interrupted work.

    With allow_connect=False, a headless tick leaves durable receipts for the next
    live owner instead of ensuring or spawning a gateway.
    """
    from gateway.session_cron import owner_for_home, operation
    from hermes_constants import get_hermes_home
    from hermes_cli.gateway_client import connect_gateway
    from cron.executions import FIRER_FINISHED_STATES, execution_owner_live, get_execution
    from cron.jobs import get_job, pause_job
    from cron.scheduler import (_RunDelivery, _FireOwnership, _apply_agent_failure_marker,
                                _fire_secret_scope, _save_compose_deliver)
    from cron.scheduler_bookkeeping import fail_empty_response, finish_completed_run
    from utils import atomic_json_write
    import logging

    root = get_hermes_home() / 'cron' / 'admissions'
    for journal in sorted(root.glob('*.json')):
        try:
            record = json.loads(journal.read_text(encoding='utf-8-sig'))
            params = record['params']
            if journal != journal_path(params['job_id'], params['request_id']):
                raise ValueError('cron journal identity conflict')
            if execution_owner_live(params['request_id'], params['job_id']):
                # Its firer (this process included) still owns the row and its tail: re-saving the
                # output or re-marking the job on every tick would duplicate its side effects.
                continue
            row = get_execution(params['request_id'])
            if row is not None and row['job_id'] == params['job_id'] and row['status'] in FIRER_FINISHED_STATES:
                # The firer booked this attempt's terminal outcome itself (ownership lost, shutdown
                # interrupt, a crashed tail): the receipt is not a result to save or deliver again.
                journal.unlink(missing_ok=True)
                continue
            if 'refusal' in record:
                state = {'status': 'terminal', 'result': record['refusal'], 'job': record['job']}
            else:
                owner = owner_for_home(get_hermes_home())
                if owner is None and not allow_connect:
                    continue
                async def observe():
                    if owner is not None:
                        return await operation(owner[0], 'recover', params)
                    async with connect_gateway() as client:
                        return await client.rpc('cron.recover', **params)
                if owner is not None:
                    state = asyncio.run_coroutine_threadsafe(observe(), owner[1]).result(timeout=20)
                else:
                    state = asyncio.run(observe())
            if _retire_deleted_job(state, params, journal):
                continue
            if state['status'] == 'missing':
                # The owner holds no admission for this fire: a definite non-admission, booked as
                # the same failed run the in-submit refusal books. Only ``unknown`` pauses.
                current = get_job(params['job_id'])
                error = 'Cron admission missing: the owner never admitted this fire'
                state = {'status': 'terminal', 'job': current,
                         'result': [False, f'# Cron Job: {params["job_id"]} (FAILED)\n\n{error}\n', '', error]}
            if state['status'] != 'terminal':
                if state['status'] == 'unknown' and not record.get('pause_recorded'):
                    reason = 'Canonical cron unknown; no automatic re-execution'
                    record['pause_recorded'] = _pause_identity(pause_job(params['job_id'], reason=reason))
                    atomic_json_write(journal, record, mode=0o600, fsync_dir=True)
                continue
            success, output, answer, error = state['result']
            job = dict(state['job'], **(state.get('job_flags') or {}))
            job['execution_id'] = params['request_id']
            job['_run_session_id'] = state.get('session_id')
            # The same result verdicts as the ordinary tail: an agent-declared [CRON_FAILURE] and a
            # blank answer are failures, whichever process books them.
            success, error, declared = _apply_agent_failure_marker(job, success, error, answer)
            delivery = _RunDelivery(job, success, error, agent_declared=declared)
            # The canonical receipt supplies the result; a dead scheduler's fire claim does not
            # authorize replay and must not prevent finishing its durable bookkeeping.
            fence = _FireOwnership(dict(job, fire_claim=None))
            # The fire body resolves delivery inside the firing profile's secret scope
            # (_install_fire_secret_scope); recovery runs on the tick path, which installs none, so
            # the recovery tail must bind the same scope itself: the delivery lookup reads
            # <PLATFORM>_HOME_CHANNEL through get_secret and fails closed under multiplexing (#151918).
            with _fire_secret_scope():
                _save_compose_deliver(delivery, fence, answer, output, adapters=None, loop=None,
                                     verbose=False, execution_token=None)
                fail_empty_response(delivery, answer)
            if finish_completed_run(delivery, None, params['request_id'], recovered=True):
                _lift_pause(params['job_id'], record.get('pause_recorded'))
        except Exception:
            logging.getLogger(__name__).warning('Cron receipt recovery deferred: %s', journal, exc_info=True)
