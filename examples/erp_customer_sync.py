"""Mirror ERP customers into Landax, as xledger2landax does: create new, update changed, deactivate removed."""

from dataclasses import dataclass

import pylandax
from pylandax.models import Customer, CustomerWithRelations, Participant


@dataclass
class ErpCustomer:
    number: str
    name: str
    org_number: str
    zip_code: str | None
    contact_person_id: int | None


SYNCED_FIELDS = {"Number", "FirstName", "OrganizationNumber", "PostNumber", "IsActive"}


def to_landax(erp: ErpCustomer) -> Customer:
    return Customer(
        Number=erp.number,
        FirstName=erp.name,
        OrganizationNumber=erp.org_number,
        PostNumber=erp.zip_code,
        IsActive=True,
    )


def changes(current: CustomerWithRelations, wanted: Customer) -> dict:
    now = current.model_dump(include=SYNCED_FIELDS)
    return {
        k: v for k, v in wanted.model_dump(include=SYNCED_FIELDS).items() if now[k] != v
    }


def link_contact_person(
    client: pylandax.Client, customer_id: int, contact_person_id: int
) -> None:
    linked = client.participants.list(
        where=t"TargetCustomerId eq {customer_id} and ContactPersonId eq {contact_person_id}",
        select="Id",
    )
    if not linked:
        client.participants.create(
            Participant(TargetCustomerId=customer_id, ContactPersonId=contact_person_id)
        )


def sync(client: pylandax.Client, erp_customers: list[ErpCustomer]) -> None:
    existing = {
        c.Number: c
        for c in client.customers.list(select=sorted(SYNCED_FIELDS))
        if c.Number
    }

    for erp in erp_customers:
        wanted = to_landax(erp)
        current = existing.get(erp.number)
        if current is None:
            current = client.customers.create(wanted)
        elif diff := changes(current, wanted):
            client.customers.update(current.Id, diff)
        if erp.contact_person_id is not None:
            link_contact_person(client, current.Id, erp.contact_person_id)

    in_erp = {erp.number for erp in erp_customers}
    for number, customer in existing.items():
        if number not in in_erp and customer.IsActive:
            client.customers.update(customer.Id, {"IsActive": False})


if __name__ == "__main__":
    sync(pylandax.Client.from_env(), erp_customers=[])
