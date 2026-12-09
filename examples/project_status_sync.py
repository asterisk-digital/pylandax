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
    excluded = " and ".join(f"StatusId ne {s}" for s in EXCLUDED_STATUS_IDS)
    return client.projects.list(
        where=(
            f"{excluded} and IsMainProject eq true and TypeId eq {PROJECT_TYPE_ID} "
            f"and ChangedDateTime gt {since:%Y-%m-%dT%H:%M:%SZ}"
        ),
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
