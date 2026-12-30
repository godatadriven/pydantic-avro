import json

import pytest

from pydantic_avro.from_avro.avro_to_pydantic import avsc_to_pydantic, convert_file


def test_avsc_to_pydantic_empty():
    pydantic_code = avsc_to_pydantic({"name": "Test", "type": "record", "fields": []})
    assert "class Test(BaseModel):\n    pass" in pydantic_code


def test_avsc_to_pydantic_unsupported_type():
    with pytest.raises(AttributeError, match="Type not supported"):
        avsc_to_pydantic({"name": "Test", "fields": []})


def test_avsc_to_pydantic_missing_name():
    with pytest.raises(AttributeError, match="Name is required"):
        avsc_to_pydantic({"type": "record", "fields": []})


def test_avsc_to_pydantic_missing_fields():
    with pytest.raises(AttributeError, match="Fields are required"):
        avsc_to_pydantic({"name": "Test", "type": "record"})


def test_avsc_to_pydantic_primitive():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {"name": "col1", "type": "string"},
                {"name": "col2", "type": "int"},
                {"name": "col3", "type": "long"},
                {"name": "col4", "type": "double"},
                {"name": "col5", "type": "float"},
                {"name": "col6", "type": "boolean"},
                {"name": "col7", "type": "bytes"},
            ],
        }
    )
    assert (
        "class Test(BaseModel):\n"
        "    col1: str\n"
        "    col2: int = Field(..., ge=-2**31, le=(2**31 - 1))\n"
        "    col3: int\n"
        "    col4: float\n"
        "    col5: float\n"
        "    col6: bool\n"
        "    col7: bytes" in pydantic_code
    )


def test_avsc_to_pydantic_map():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {
                    "name": "col1",
                    "type": {"type": "map", "values": "string", "default": {}},
                },
            ],
        }
    )
    assert "class Test(BaseModel):\n" "    col1: Dict[str, str]" in pydantic_code


def test_avsc_to_pydantic_map_missing_values():
    with pytest.raises(AttributeError, match="Values are required for map type"):
        avsc_to_pydantic(
            {
                "name": "Test",
                "type": "record",
                "fields": [
                    {
                        "name": "col1",
                        "type": {"type": "map", "values": None, "default": {}},
                    },
                ],
            }
        )


def test_avsc_to_pydantic_map_nested_object():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {
                    "name": "col1",
                    "type": {
                        "type": "map",
                        "values": {
                            "type": "record",
                            "name": "Nested",
                            "fields": [{"name": "col1", "type": "string"}],
                        },
                        "default": {},
                    },
                },
            ],
        }
    )
    assert "class Test(BaseModel):\n" "    col1: Dict[str, Nested]" in pydantic_code
    assert "class Nested(BaseModel):\n" "    col1: str" in pydantic_code


def test_avsc_to_pydantic_map_nested_array():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {
                    "name": "col1",
                    "type": {
                        "type": "map",
                        "values": {
                            "type": "array",
                            "items": "string",
                        },
                        "default": {},
                    },
                },
            ],
        }
    )
    assert "class Test(BaseModel):\n" "    col1: Dict[str, List[str]]" in pydantic_code


def test_avsc_to_pydantic_optional_map_primitive_value():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {"name": "col1", "type": ["null", {"type": "map", "values": "string"}], "default": "null"},
            ],
        }
    )
    assert 'col1: Optional[Dict[str, str]] = "null"' in pydantic_code


def test_avsc_to_pydantic_optional_list_with_optional_records():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "PyScGenClass",
            "type": "record",
            "fields": [
                {
                    "name": "document_list",
                    "type": [
                        "null",
                        {
                            "type": "array",
                            "items": [
                                "null",
                                {
                                    "name": "document_list_record",
                                    "type": "record",
                                    "fields": [
                                        {
                                            "name": "float",
                                            "type": [
                                                "null",
                                                "float"
                                            ]
                                        },
                                        {
                                            "name": "int",
                                            "type": [
                                                "null",
                                                "int"
                                            ]
                                        },
                                        {
                                            "name": "string",
                                            "type": [
                                                "null",
                                                "string"
                                            ]
                                        }
                                    ]
                                }
                            ]
                        }
                    ]
                }
            ]
        }
    )
    assert 'document_list: Optional[List[Optional[document_list_record]]]' in pydantic_code


def test_avsc_to_pydantic_map_with_union_types_and_list_of_values():
    pydantic_code = avsc_to_pydantic(
       {
          "namespace": "com.example",
          "type": "record",
          "name": "TestEvent",
          "fields": [
            {
              "name": "event_data",
              "type": {
                "type": "map",
                "values": ["null", "string"]
              },
              "default": {}
            }
          ]
        }
    )
    print(pydantic_code)
    assert 'event_data: Dict[str, Optional[str]] = {}' in pydantic_code


def test_avsc_to_pydantic_logical():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {
                    "name": "col1",
                    "type": {"type": "int", "logicalType": "date"},
                },
                {
                    "name": "col2",
                    "type": {"type": "long", "logicalType": "time-micros"},
                },
                {
                    "name": "col3",
                    "type": {"type": "long", "logicalType": "time-millis"},
                },
                {
                    "name": "col4",
                    "type": {"type": "long", "logicalType": "timestamp-micros"},
                },
                {
                    "name": "col5",
                    "type": {"type": "long", "logicalType": "timestamp-millis"},
                },
            ],
        }
    )
    assert (
        "class Test(BaseModel):\n"
        "    col1: date\n"
        "    col2: time\n"
        "    col3: time\n"
        "    col4: datetime\n"
        "    col5: datetime" in pydantic_code
    )


TIMESTAMP = {"type": "long", "logicalType": "timestamp-micros"}


@pytest.mark.parametrize(
    "avro_type, python_type",
    [
        (["null", TIMESTAMP], "Optional[datetime]"),
        (["null", {"type": "int", "logicalType": "date"}], "Optional[date]"),
        (["null", {"type": "long", "logicalType": "time-micros"}], "Optional[time]"),
        (["null", {"type": "string", "logicalType": "uuid"}], "Optional[UUID]"),
        (["null", {"type": "bytes", "logicalType": "decimal", "precision": 4, "scale": 2}], "Optional[Decimal]"),
        ([TIMESTAMP, "string"], "Union[datetime,str]"),
        ({"type": "array", "items": TIMESTAMP}, "List[datetime]"),
        ({"type": "array", "items": ["null", TIMESTAMP]}, "List[Optional[datetime]]"),
        ({"type": "map", "values": TIMESTAMP}, "Dict[str, datetime]"),
    ],
)
def test_avsc_to_pydantic_nested_logical(avro_type, python_type):
    schema = {"name": "Test", "type": "record", "fields": [{"name": "col1", "type": avro_type}]}
    assert avsc_to_pydantic(schema).endswith(f"    col1: {python_type}\n")


@pytest.mark.parametrize(
    "field, python_type",
    [
        ({"type": {"type": "string", "avro.java.string": "String"}}, "str"),
        ({"type": {"type": "long", "logicalType": "local-timestamp-micros"}}, "int"),
        ({"type": ["null", {"type": "long", "logicalType": "local-timestamp-micros"}]}, "Optional[int]"),
        ({"type": "long", "logicalType": "timestamp-micros"}, "int"),
    ],
    ids=["primitive as object", "unknown logical type", "unknown logical type in union", "logical type on the field"],
)
def test_avsc_to_pydantic_underlying_type(field, python_type):
    schema = {"name": "Test", "type": "record", "fields": [{"name": "col1", **field}]}
    assert avsc_to_pydantic(schema).endswith(f"    col1: {python_type}\n")


def test_avsc_to_pydantic_complex():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {
                    "name": "col1",
                    "type": {
                        "name": "Nested",
                        "type": "record",
                        "fields": [],
                    },
                },
                {
                    "name": "col2",
                    "type": {
                        "type": "array",
                        "items": "int",
                    },
                },
                {
                    "name": "col3",
                    "type": {
                        "type": "array",
                        "items": "Nested",
                    },
                },
            ],
        }
    )
    assert (
        "class Test(BaseModel):\n"
        "    col1: Nested\n"
        "    col2: List[int]\n"
        "    col3: List[Nested]\n" in pydantic_code
    )

    assert "class Nested(BaseModel):\n    pass\n" in pydantic_code


def test_default():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {"name": "col1", "type": "string", "default": "test"},
                {"name": "col2_1", "type": ["null", "string"], "default": None},
                {
                    "name": "col2_2",
                    "type": ["string", "null"],
                    "default": "default_str",
                },
                {
                    "name": "col3",
                    "type": {"type": "map", "values": "string"},
                    "default": {"key": "value"},
                },
                {"name": "col4", "type": "boolean", "default": True},
                {"name": "col5", "type": "boolean", "default": False},
            ],
        }
    )
    assert (
        "class Test(BaseModel):\n"
        '    col1: str = "test"\n'
        "    col2_1: Optional[str] = None\n"
        '    col2_2: Optional[str] = "default_str"\n'
        '    col3: Dict[str, str] = {"key": "value"}\n'
        "    col4: bool = True\n"
        "    col5: bool = False\n" in pydantic_code
    )


def test_enums():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {
                    "name": "c1",
                    "type": {
                        "type": "enum",
                        "symbols": ["passed", "failed"],
                        "name": "Status",
                    },
                },
            ],
        }
    )

    assert "class Test(BaseModel):\n" "    c1: Status" in pydantic_code

    assert "class Status(StrEnum):\n" '    passed = "passed"\n' '    failed = "failed"' in pydantic_code


def test_enums_nullable():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {
                    "name": "c1",
                    "type": [
                        "null",
                        {
                            "type": "enum",
                            "symbols": ["passed", "failed"],
                            "name": "Status",
                        },
                    ],
                },
            ],
        }
    )

    assert "class Test(BaseModel):\n" "    c1: Optional[Status]" in pydantic_code

    assert "class Status(StrEnum):\n" '    passed = "passed"\n' '    failed = "failed"' in pydantic_code


def test_enums_reuse():
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [
                {
                    "name": "c1",
                    "type": {
                        "type": "enum",
                        "symbols": ["passed", "failed"],
                        "name": "Status",
                    },
                },
                {"name": "c2", "type": "Status"},
            ],
        }
    )

    assert "class Test(BaseModel):\n" "    c1: Status\n" "    c2: Status" in pydantic_code

    assert "class Status(StrEnum):\n" '    passed = "passed"\n' '    failed = "failed"' in pydantic_code


def test_unions():
    pydantic_code = avsc_to_pydantic(
        {
            "type": "record",
            "name": "Test",
            "fields": [
                {
                    "name": "a_union",
                    "type": [
                        "null",
                        "long",
                        "string",
                        {
                            "type": "record",
                            "name": "ARecord",
                            "fields": [
                                {
                                    "name": "values",
                                    "type": {"type": "map", "values": "string"},
                                }
                            ],
                        },
                    ],
                },
                {
                    "name": "b_union",
                    "type": [
                        "long",
                        "string",
                        "ARecord",
                    ],
                },
            ],
        }
    )

    assert "a_union: Optional[Union[int,str,ARecord]]" in pydantic_code
    assert "b_union: Union[int,str,ARecord]" in pydantic_code


def test_int():
    pydantic_code = avsc_to_pydantic(
        {
            "type": "record",
            "name": "Test",
            "fields": [
                {
                    "name": "c1",
                    "type": "int",
                },
            ],
        }
    )

    assert "c1: int = Field(..., ge=-2**31, le=(2**31 - 1))" in pydantic_code


def test_convert_file(tmp_path):
    # Create a temporary avsc file
    avsc_file = tmp_path / "test.avsc"
    output_file = tmp_path / "output.py"
    avsc_content = {"name": "Test", "type": "record", "fields": []}
    avsc_file.write_text(json.dumps(avsc_content))

    # Call the function with the path of the temporary file
    convert_file(str(avsc_file), output_path=str(output_file))

    # Assert that the output matches the expected output
    expected_output = """
from datetime import date, datetime, time
from decimal import Decimal
from enum import StrEnum
from typing import List, Optional, Dict, Union
from uuid import UUID

from pydantic import BaseModel, Field


class Test(BaseModel):
    pass
"""
    assert output_file.read_text() == expected_output


def test_generated_enum_is_a_strenum_and_str_returns_the_value():
    """Regression for #162: on Python >= 3.11 ``str()`` of a ``(str, Enum)`` member is ``"Status.passed"``,
    so generated enums must be ``StrEnum`` for ``str(member)`` to be the Avro symbol."""
    pydantic_code = avsc_to_pydantic(
        {
            "name": "Test",
            "type": "record",
            "fields": [{"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["passed", "failed"]}}],
        }
    )
    namespace: dict = {}
    exec(pydantic_code, namespace)
    assert str(namespace["Status"].passed) == "passed"
    assert f"{namespace['Status'].failed}" == "failed"
    assert namespace["Test"](status="passed").status is namespace["Status"].passed


INJECTED = "__import__('os').system('true')"


@pytest.mark.parametrize(
    "schema",
    [
        pytest.param(
            {"name": "Test", "type": "record", "fields": [{"name": f"a: str = {INJECTED};b", "type": "string"}]},
            id="field-name-statement",
        ),
        pytest.param(
            {"name": "Test", "type": "record", "fields": [{"name": f"a: str = {INJECTED}\n    b", "type": "string"}]},
            id="field-name-newline",
        ),
        pytest.param(
            {"name": "Test", "type": "record", "fields": [{"name": "a\n", "type": "string"}]},
            id="field-name-trailing-newline",
        ),
        pytest.param(
            {"name": f"Test(BaseModel):\n    pass\n{INJECTED}\nclass Z", "type": "record", "fields": []},
            id="record-name",
        ),
        pytest.param(
            {
                "name": "Test",
                "type": "record",
                "fields": [
                    {"name": "a", "type": {"type": "record", "name": f"Nested:\n    pass\n{INJECTED}\nclass Z", "fields": []}}
                ],
            },
            id="nested-record-name",
        ),
        pytest.param(
            {
                "name": "Test",
                "type": "record",
                "fields": [
                    {"name": "a", "type": {"type": "enum", "name": f"E(StrEnum):\n    x = {INJECTED}\nclass Z", "symbols": ["x"]}}
                ],
            },
            id="enum-name",
        ),
        pytest.param(
            {
                "name": "Test",
                "type": "record",
                "fields": [{"name": "a", "type": {"type": "enum", "name": "E", "symbols": [f"x = {INJECTED}\n    y"]}}],
            },
            id="enum-symbol",
        ),
        pytest.param(
            {
                "name": "Test",
                "type": "record",
                "fields": [{"name": "a", "type": ["null", {"type": "enum", "name": "E", "symbols": ['x"; ' + INJECTED + ' #']}]}],
            },
            id="unioned-enum-symbol",
        ),
        pytest.param(
            {"name": "Test", "type": "record", "fields": [{"name": 1, "type": "string"}]},
            id="non-string-name",
        ),
    ],
)
def test_names_that_are_not_avro_names_are_rejected(schema):
    """Names are written into the generated source, so anything but an Avro name must stop generation."""
    with pytest.raises(ValueError, match="Invalid Avro name"):
        avsc_to_pydantic(schema)


def test_convert_file_writes_nothing_for_an_invalid_name(tmp_path):
    avsc_file = tmp_path / "evil.avsc"
    avsc_file.write_text(
        json.dumps({"name": "Test", "type": "record", "fields": [{"name": f"a: str = {INJECTED};b", "type": "string"}]})
    )
    output_file = tmp_path / "model.py"
    with pytest.raises(ValueError, match="Invalid Avro name"):
        convert_file(str(avsc_file), str(output_file))
    assert not output_file.exists()
