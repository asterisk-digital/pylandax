from pylandax.models import (
    AbsenseWithRelations,
    CoworkerWithRelations,
    DocumentType,
    IncidentWithRelations,
    NotificationRule,
    Task,
)


def test_fields_keep_api_names_even_when_named_like_their_type():
    absence = AbsenseWithRelations.model_validate({"Coworker": {"Id": 1}})
    assert type(absence.Coworker).__name__ == "Coworker"
    incident = IncidentWithRelations.model_validate({"Status": {"Text": "Open"}})
    assert type(incident.Status).__name__ == "IncidentStatus"


def test_relations_missing_from_the_spec_are_added_from_metadata():
    coworker = CoworkerWithRelations.model_validate(
        {"TagReference1": {"Id": 3}, "Competences": [{"Id": 4}]}
    )
    assert type(coworker.TagReference1).__name__ == "PersonTagReference1"
    assert coworker.Competences[0].Id == 4


def test_unknown_fields_are_kept():
    assert DocumentType.model_validate({"Id": 1, "NewField": "x"}).model_extra == {
        "NewField": "x"
    }


def test_tolerates_shapes_that_contradict_the_spec():
    task = Task.model_validate({"RepeatLimitType": 1, "ProductIds": ""})
    assert task.RepeatLimitType == "1"
    rule = NotificationRule.model_validate(
        {"Config": {"Template": {"TemplateOptions": []}}}
    )
    assert rule.Config.Template.TemplateOptions == {}


def test_repr_hides_unset_fields():
    assert repr(Task(Id=1)) == "Task(Id=1)"
