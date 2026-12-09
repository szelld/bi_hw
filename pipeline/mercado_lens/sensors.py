"""Visszajátszó szenzor: gondoskodik az inicializálásról, a kezdőállapot egyszeri betöltéséről,
majd REPLAY_INTERVAL_SECONDS-enként egy napot léptet. Ha az előző futás még tart vagy
elbukott, nem lép tovább – így nem torlódnak a futások, és a napok sorrendje sem borul fel.
"""
from datetime import date, datetime, timedelta, timezone

from dagster import (
    DagsterRunStatus,
    DefaultSensorStatus,
    RunRequest,
    RunsFilter,
    SkipReason,
    sensor,
)

from . import config as settings
from . import resources
from .jobs import analysis_job, bootstrap_job, daily_job, init_job
from .partitions import LOAD_FROM_TAG

ACTIVE = [
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.NOT_STARTED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
    DagsterRunStatus.CANCELING,
]
JOBS = ("init_job", "bootstrap_job", "daily_job", "analysis_job")


def next_action(
    init_done: bool,
    last_replayed: date | None,
    last_analysis: date | None,
    replay_start: date,
    replay_end: date,
    partition_start: date,
) -> tuple[str, date | None, date | None]:
    """A szenzor döntése tiszta függvényként (egységtesztelhető).

    Visszaad: (művelet, tartomány eleje, tartomány vége), ahol a művelet:
    init | bootstrap | analysis | day | done
    """
    if not init_done:
        return "init", None, None
    if last_replayed is None:
        # kezdőállapot: a REPLAY_START előtti napok egyetlen futásban
        end = min(replay_start - timedelta(days=1), replay_end)
        if end >= partition_start:
            return "bootstrap", partition_start, end
        return "day", partition_start, partition_start
    # elemzések: a kezdőállapot után, minden hónap utolsó visszajátszott napja után és a végén
    month_closed = (last_replayed + timedelta(days=1)).day == 1
    if last_analysis != last_replayed and (last_analysis is None or month_closed or last_replayed >= replay_end):
        return "analysis", last_replayed, last_replayed
    if last_replayed >= replay_end:
        return "done", None, None
    following = last_replayed + timedelta(days=1)
    return "day", following, following


@sensor(
    jobs=[init_job, bootstrap_job, daily_job, analysis_job],
    # sűrűn ránéz a futásokra, de két nap indítása között legalább REPLAY_INTERVAL_SECONDS telik el
    minimum_interval_seconds=min(15, settings.REPLAY_INTERVAL_SECONDS),
    default_status=DefaultSensorStatus.RUNNING,
    description="Visszajátszás: inicializálás -> kezdőállapot egy futásban -> naponként egy partíció.",
)
def replay_sensor(context):
    instance = context.instance
    for job_name in JOBS:
        if instance.get_runs(filters=RunsFilter(job_name=job_name, statuses=ACTIVE), limit=1):
            return SkipReason(f"Folyamatban lévő futás ({job_name}); megvárjuk.")

    latest = {name: (instance.get_runs(filters=RunsFilter(job_name=name), limit=1) or [None])[0] for name in JOBS}
    for job_name in ("init_job", "bootstrap_job", "daily_job"):
        run = latest[job_name]
        if run is not None and run.status in (DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED):
            return SkipReason(
                f"A legutóbbi {job_name} futás hibára futott ({run.run_id[:8]}). A visszajátszás áll, a dashboardok a "
                "legutóbbi ellenőrzött állapotot mutatják. Javítás után indítsd újra a futást a Dagster felületén."
            )

    init_done = bool(
        instance.get_runs(filters=RunsFilter(job_name="init_job", statuses=[DagsterRunStatus.SUCCESS]), limit=1)
    )
    last_replayed = resources.scalar("select max(replay_day_end) from dq.replay_log") if init_done else None
    cursor = context.cursor or ""
    last_analysis = date.fromisoformat(cursor) if cursor else None

    action, start, end = next_action(
        init_done, last_replayed, last_analysis, settings.REPLAY_START, settings.REPLAY_END, settings.PARTITION_START
    )
    if action == "init":
        return RunRequest(job_name="init_job", tags={"replay": "init"})
    if action == "analysis":
        context.update_cursor(last_replayed.isoformat())
        return RunRequest(job_name="analysis_job", tags={"replay": "analysis", "replay_day": last_replayed.isoformat()})
    if action == "done":
        return SkipReason(f"A visszajátszás a végére ért ({settings.REPLAY_END}).")
    if action == "bootstrap":
        # a REPLAY_START előtti teljes előzmény egyetlen futásban, az utolsó nap (end) állapotában
        return RunRequest(
            job_name="bootstrap_job",
            partition_key=end.isoformat(),
            tags={"replay": "bootstrap", LOAD_FROM_TAG: start.isoformat()},
        )
    records = instance.get_run_records(filters=RunsFilter(job_name="daily_job"), limit=1)
    if records:
        since_last = (datetime.now(timezone.utc) - records[0].create_timestamp.astimezone(timezone.utc)).total_seconds()
        if since_last < settings.REPLAY_INTERVAL_SECONDS:
            return SkipReason(
                f"A következő nap ({start}) {settings.REPLAY_INTERVAL_SECONDS - since_last:.0f} mp múlva indul "
                f"(REPLAY_INTERVAL_SECONDS = {settings.REPLAY_INTERVAL_SECONDS})."
            )
    return RunRequest(job_name="daily_job", partition_key=start.isoformat(), tags={"replay": "day"})
