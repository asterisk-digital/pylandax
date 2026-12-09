"""Move main projects forward in status when milestone dates are filled in, as projectstatussync does."""

from datetime import UTC, datetime, timedelta

import pylandax
from pylandax.models import ProjectWithRelations

PROJECT_TYPE_ID = 4
EXCLUDED_STATUS_IDS = [5, 15, 41, 43]
# Milestone date field -> status it implies, latest milestone first.
RULES = [("Date5", 12), ("Date3", 9), ("ContractDate", 7)]
DATE_FIELDS = [field for field, _ in RULES]


def changed_main_projects(
    client: pylandax.Client, since: datetime
) -> list[ProjectWithRelations]:
    return client.projects.list(
        # Plain `not (... in ...)` would also drop projects with no status.
        where=t"(StatusId eq null or not (StatusId in {EXCLUDED_STATUS_IDS})) "
        t"and IsMainProject eq true and TypeId eq {PROJECT_TYPE_ID} "
        t"and ChangedDateTime gt {since}",
        select=["Name", "StatusId", *DATE_FIELDS],
    )


def target_status(project: ProjectWithRelations) -> int | None:
    for field, status_id in RULES:
        if getattr(project, field) is not None:
            return status_id
    return None


def sync(client: pylandax.Client, lookback: timedelta = timedelta(days=90)) -> None:
    for project in changed_main_projects(client, datetime.now(UTC) - lookback):
        status_id = target_status(project)
        if status_id is not None and status_id != project.StatusId:
            client.projects.update(project.Id, {"StatusId": status_id})
            print(f"{project.Name}: status {project.StatusId} -> {status_id}")


if __name__ == "__main__":
    sync(pylandax.Client.from_env())
