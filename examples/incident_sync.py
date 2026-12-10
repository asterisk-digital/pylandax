"""Upsert incidents reported in an external system, as smartdok2landax and proresult2landax do.

Landax incidents carry the source system's id in Tag11 and a tag (TagTypeIds) marking them as synced.
"""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from itertools import batched

import pylandax
from pylandax import Projection
from pylandax.models import Incident

SYNC_TAG_ID = 4
# Keep each `Tag11 in (...)` filter well under Landax's URL length limit.
IDS_PER_QUERY = 200


@dataclass
class Report:
    event_id: str
    title: str
    description: str
    happened_at: datetime
    images: list[tuple[str, bytes]]


class SyncedIncident(Projection):
    Id: int
    Tag11: str


def find_synced(client: pylandax.Client, event_ids: Iterable[str]) -> dict[str, int]:
    found: dict[str, int] = {}
    for chunk in batched(event_ids, IDS_PER_QUERY):
        rows = client.incidents.list(
            where=t"contains(TagTypeIds,{SYNC_TAG_ID}) and Tag11 in {chunk}",
            select=SyncedIncident,
        )
        found.update({row.Tag11: row.Id for row in rows})
    return found


def to_landax(report: Report) -> Incident:
    return Incident(
        Subject=report.title[:250] or f"Report {report.event_id}",
        Description=report.description,
        IncidentDateTime=report.happened_at,
        Tag11=report.event_id,
        TagTypeIds=[SYNC_TAG_ID],
    )


def upload_missing_images(
    client: pylandax.Client, incident_id: int, report: Report
) -> Iterator[str]:
    existing = {
        doc.FileName.lower()
        for doc in client.incidents.linked_documents(incident_id)
        if doc.FileName
    }
    for filename, data in report.images:
        if filename.lower() not in existing:
            client.documents.upload_linked(
                data, filename, model=Incident, record_id=incident_id
            )
            yield filename


def sync(client: pylandax.Client, reports: list[Report]) -> None:
    synced = find_synced(client, (r.event_id for r in reports))
    for report in reports:
        incident_id = synced.get(report.event_id)
        if incident_id is None:
            incident_id = client.incidents.create(to_landax(report)).Id
        else:
            client.incidents.update(incident_id, to_landax(report))
        for filename in upload_missing_images(client, incident_id, report):
            print(f"incident {incident_id}: uploaded {filename}")


if __name__ == "__main__":
    sync(pylandax.Client.from_env(), reports=[])
