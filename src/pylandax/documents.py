from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import IO, Any

from . import models
from ._base import LandaxModel
from .resource import Resource, _validate

type FileData = bytes | IO[bytes] | Path


def _read(file: FileData) -> bytes:
    if isinstance(file, Path):
        return file.read_bytes()
    if isinstance(file, bytes):
        return file
    return file.read()


def _fields(
    dto: type[LandaxModel],
    item: LandaxModel | Mapping[str, Any] | None,
    **overrides: Any,
) -> str:
    if not isinstance(item, LandaxModel):
        item = dto(**(item or {}))
    data = item.model_dump(mode="json", exclude_unset=True)
    data.update({k: v for k, v in overrides.items() if v is not None})
    return json.dumps(data)


class DocumentsResource(
    Resource[models.Document, models.DocumentRecord, models.DocumentRelation]
):
    def content(self, document_id: int, *, as_pdf: bool = False) -> bytes | None:
        """File content of a document. Returns None while Landax is still rendering the PDF (HTTP 202)."""
        response = self.client.http.request(
            "GET",
            "Documents/GetContent",
            params={"documentid": document_id, "original": not as_pdf, "encode": "raw"},
        )
        return None if response.status_code == 202 else response.content

    def push_content(self, document_id: int, file: FileData) -> None:
        """Replace the file content of an existing document."""
        self.client.http.request(
            "POST",
            "Documents/PushContent",
            params={"documentid": document_id, "encode": "raw"},
            data=_read(file),
        )

    def upload(
        self,
        file: FileData,
        filename: str | None = None,
        *,
        folder_id: int | None = None,
        document: models.CreateDocumentDto | Mapping[str, Any] | None = None,
    ) -> models.CreatedDocumentDto:
        """Upload a new document, e.g. `upload(Path("report.pdf"), folder_id=12)`."""
        response = self.client.http.request(
            "POST",
            "Documents/CreateDocument",
            files={
                "document": (
                    None,
                    _fields(models.CreateDocumentDto, document, FolderId=folder_id),
                ),
                "fileData": (filename or _name(file), _read(file)),
            },
        )
        return _validate(
            models.CreatedDocumentDto, self.client.http.json(response)["value"]
        )

    def upload_linked(
        self,
        file: FileData,
        filename: str | None = None,
        *,
        model: type[models.LinkableModel],
        record_id: int,
        folder_id: int | None = None,
        document: models.CreateDocumentWithLinkDto | Mapping[str, Any] | None = None,
    ) -> models.CreatedDocumentWithLinkDto:
        """Upload a document linked to a record, e.g. `upload_linked(img, "a.jpg", model=Incident, record_id=42)`."""
        response = self.client.http.request(
            "POST",
            "Documents/CreateDocumentWithLink",
            files={
                "document": (
                    None,
                    _fields(
                        models.CreateDocumentWithLinkDto,
                        document,
                        ModelName=_model_name(model),
                        RecordId=record_id,
                        LinkFolderId=folder_id,
                    ),
                ),
                "fileData": (filename or _name(file), _read(file)),
            },
        )
        return _validate(
            models.CreatedDocumentWithLinkDto, self.client.http.json(response)["value"]
        )


def _name(file: FileData) -> str:
    if isinstance(file, Path):
        return file.name
    name = getattr(file, "name", None)
    if isinstance(name, str):
        return Path(name).name
    raise ValueError("filename is required when uploading raw bytes")


def _model_name(model: type[models.LinkableModel]) -> str:
    name = model.__name__.removesuffix("WithRelations").removesuffix("Record")
    if name not in models.LINKABLE_MODELS:
        raise ValueError(f"Landax can't link documents to {name} records")
    return name
