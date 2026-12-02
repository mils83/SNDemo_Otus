from dialogs import dialog_id


def test_dialog_id_symmetry():
    assert dialog_id(3, 7) == dialog_id(7, 3)


def test_dialog_id_format():
    assert dialog_id(7, 3) == "3:7"


def test_dialog_id_distinct_pairs():
    assert dialog_id(1, 2) != dialog_id(1, 3)