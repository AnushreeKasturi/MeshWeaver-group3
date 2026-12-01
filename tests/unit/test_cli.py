import pytest

from meshweaver import examples
from meshweaver.cli import build_parser, load_function, parse_call_args, parse_value


def test_load_function():
    assert load_function("meshweaver.examples:estimate_pi") is examples.estimate_pi


@pytest.mark.parametrize("spec", [
    "meshweaver.examples",            # no :function
    "meshweaver.examples:nope",       # missing function
    "no_such_module_xyz:f",           # missing module
    ":f",
])
def test_load_function_errors(spec):
    with pytest.raises(ValueError):
        load_function(spec)


@pytest.mark.parametrize("text, value", [
    ("7", 7), ("2.5", 2.5), ("'hi'", "hi"), ("[1, 2]", [1, 2]),
    ("None", None), ("hello", "hello"), ("1+", "1+"),
])
def test_parse_value(text, value):
    assert parse_value(text) == value


def test_parse_call_args_splits_keywords():
    args, kwargs = parse_call_args(["7", "seconds=0.5", "text", "a=b=c", "x-y=1"])
    assert args == [7, "text", "x-y=1"]
    assert kwargs == {"seconds": 0.5, "a": "b=c"}


def test_parser_has_the_three_commands():
    p = build_parser()
    a = p.parse_args(["submit", "meshweaver.examples:slow_square", "3",
                      "--seed", "127.0.0.1:9000", "--repeat", "4", "--parallel"])
    assert a.command == "submit" and a.args == ["3"] and a.repeat == 4 and a.parallel
    d = p.parse_args(["dashboard", "--seed", "127.0.0.1:9000", "--once"])
    assert d.command == "dashboard" and d.once
    with pytest.raises(SystemExit):
        p.parse_args(["dashboard"])          # --seed is required


def test_examples_run_locally():
    assert abs(examples.estimate_pi(20_000, seed=1) - 3.14159) < 0.1
    assert examples.slow_square(3, seconds=0) == 9
    assert examples.gradient_descent(target=3.0) == pytest.approx(3.0, abs=1e-4)
    with pytest.raises(RuntimeError):
        examples.fail()
