import pytest

import walle


def test_transform_tags_and_returns_the_function():
    def f(change):
        return []

    assert walle.transform(f) is f
    assert walle.kind_of(f) == "transform"


def test_batch_transform_tags():
    def f(batch):
        return batch.frame

    assert walle.batch_transform(f) is f
    assert walle.kind_of(f) == "batch"


def test_untagged_function_has_no_kind():
    assert walle.kind_of(lambda c: []) is None


def test_applied_twice_is_a_type_error():
    @walle.transform
    def f(change):
        return []

    with pytest.raises(TypeError, match="already decorated"):
        walle.transform(f)


def test_mixing_the_two_decorators_is_a_type_error():
    @walle.transform
    def f(change):
        return []

    with pytest.raises(TypeError, match="already decorated"):
        walle.batch_transform(f)


@pytest.mark.parametrize("bad", [42, "f", None, object(), len])
def test_non_function_is_a_type_error(bad):
    with pytest.raises(TypeError, match="plain function"):
        walle.transform(bad)
    with pytest.raises(TypeError, match="plain function"):
        walle.batch_transform(bad)


def test_class_is_rejected():
    class C:
        pass

    with pytest.raises(TypeError, match="plain function"):
        walle.transform(C)


def test_async_functions_are_rejected():
    async def coroutine(change):
        return []

    async def generator(change):
        yield []

    for decorator in (walle.transform, walle.batch_transform):
        with pytest.raises(TypeError, match="async"):
            decorator(coroutine)
        with pytest.raises(TypeError, match="async"):
            decorator(generator)
