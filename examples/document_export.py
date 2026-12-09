"""Export approved, published documents tagged for sync as PDFs, as documentsync does. Read-only."""

from pathlib import Path

import pylandax

SYNC_TAG_ID = 15


def export(client: pylandax.Client, target: Path) -> None:
    documents = client.documents.list(
        where=(
            "IsApproved eq true and Status eq published "
            f"and (TagReference1Ids eq {SYNC_TAG_ID} or TagReference2Ids eq {SYNC_TAG_ID})"
        ),
        select=["FileName", "RevisedDateTime"],
    )
    target.mkdir(parents=True, exist_ok=True)
    for doc in documents:
        pdf = client.documents.content(doc.Id, as_pdf=True)
        if pdf is None:
            print(f"{doc.FileName}: Landax is still rendering the PDF, retry next run")
            continue
        (target / f"{Path(doc.FileName or str(doc.Id)).stem}.pdf").write_bytes(pdf)


if __name__ == "__main__":
    export(pylandax.Client.from_env(), Path("export"))
