"""Upsert incidents reported in an external system, as smartdok2landax and proresult2landax do.

Landax incidents carry the source system's id in Tag11 and a tag (TagTypeIds) marking them as synced.
"""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from itertools import batched

import pylandax
from pylandax.models import Incident, IncidentWithRelations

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


def quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def find_synced(
    client: pylandax.Client, event_ids: Iterable[str]
) -> dict[str, IncidentWithRelations]:
    found: dict[str, IncidentWithRelations] = {}
    for chunk in batched(event_ids, IDS_PER_QUERY):
        rows = client.incidents.list(
            where=f"contains(TagTypeIds,{SYNC_TAG_ID}) and Tag11 in ({','.join(map(quote, chunk))})",
            select="Tag11",
        )
        found.update({row.Tag11: row for row in rows if row.Tag11})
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
        incident = synced.get(report.event_id)
        if incident is None:
            incident = client.incidents.create(to_landax(report))
        else:
            client.incidents.update(incident.Id, to_landax(report))
        for filename in upload_missing_images(client, incident.Id, report):
            print(f"incident {incident.Id}: uploaded {filename}")


if __name__ == "__main__":
    sync(pylandax.Client.from_env(), reports=[])
