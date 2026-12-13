import pytest

from broker.config import Settings, _team_weights


def test_bad_settings_fail_fast():
    with pytest.raises(ValueError):
        Settings(aging_step_min=0).validate()
    with pytest.raises(ValueError):
        Settings(team_weights={"nlp": float("nan")}).validate()
    with pytest.raises(ValueError):
        Settings(log_level="loud").validate()


def test_settings_are_forgiving_about_case():
    assert _team_weights("Vision=2, nlp=1") == {"vision": 2.0, "nlp": 1.0}
    assert Settings(log_level="info").validate().log_level == "INFO"
