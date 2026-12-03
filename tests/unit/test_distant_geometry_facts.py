import pandas as pd

from distant_geometry_facts import (
    CAUSE_LOOKUP,
    CAUSE_PUBLISHER,
    CAUSE_REDIRECT,
    CAUSE_UNRESOLVED,
    build_lookups,
    build_redirects,
    classify,
    collapse_facts,
    is_distant,
    names_differ,
    real_name,
    redirect_chain,
    resolve_lookup,
)

HE = "government-organisation:PB1164"
DNC = "local-authority:DNC"
EHA = "local-authority:EHA"
WBK = "local-authority:WBK"


def lookups(*rows):
    """rows of (organisation, reference, entity) or (organisation, reference, entity, resource)"""
    records = [
        {"prefix": "conservation-area", "resource": row[3] if len(row) > 3 else "",
         "organisation": row[0], "reference": row[1], "entity": row[2]}
        for row in rows
    ]
    return build_lookups(pd.DataFrame(records))


def redirects(*pairs):
    return build_redirects(pd.DataFrame(
        [{"old-entity": old, "status": "301", "entity": new} for old, new in pairs]
    ))


def source(organisation, reference, name, resource="r1"):
    return {"organisations": [organisation], "reference": reference, "name": name, "resource": resource}


def entity(number, name, organisation):
    return {"entity": number, "name": name, "organisation": organisation}


# --- lookups, resolved as the pipeline does

def test_later_lookup_row_wins_for_a_duplicate_key():
    table = lookups(("local-authority:OLD", "13", "44000549"), ("local-authority:OLD", "13", "44009963"))
    assert resolve_lookup(table, "conservation-area", "13", ["local-authority:OLD"]) == "44009963"


def test_lookup_falls_back_to_reference_without_organisation():
    table = lookups(("", "CA1", "1"))
    assert resolve_lookup(table, "conservation-area", "CA1", [DNC]) == "1"


def test_resource_specific_lookup_overrides_general_one():
    table = lookups((DNC, "45", "1"), (DNC, "45", "2", "res-2022"))
    assert resolve_lookup(table, "conservation-area", "45", [DNC], "res-2022") == "2"
    assert resolve_lookup(table, "conservation-area", "45", [DNC], "res-2023") == "1"


def test_lookup_key_is_normalised_and_old_organisation_prefix_migrated():
    table = lookups(("local-authority-eng:DNC", "Ref 45", "1"))
    assert resolve_lookup(table, "conservation-area", "ref45", [DNC]) == "1"


def test_redirect_chain_follows_to_the_end_and_stops_on_a_loop():
    assert redirect_chain("1", redirects(("1", "2"), ("2", "3"))) == ["1", "2", "3"]
    assert redirect_chain("1", redirects(("1", "2"), ("2", "1"))) == ["1", "2"]


# --- distance and names

def test_distant_needs_both_distance_and_size_tests():
    assert is_distant(5, 0)          # point 5 km away
    assert not is_distant(1.5, 0)    # under 2 km
    assert not is_distant(5, 1)      # 5 km but shape is 1 km across


def test_names_that_cannot_identify_a_feature_are_ignored():
    assert real_name("63", "63") == ""
    assert real_name("BLR_24", "BLR_24") == ""
    assert real_name("Non SHLAA NS2", "Non SHLAA NS2") == ""
    assert real_name("Article_4_Direction_s__Aylesbury_Vale_.9", "309") == ""
    assert real_name("River Wey", "40-1") == "River Wey"


def test_redirect_onto_an_entity_named_by_its_reference_is_medium_confidence():
    verdict = classify(
        source("local-authority:BUC", "70", "Land surrounding Hollow Way"),
        {"entity": "2", "name": "63", "reference": "63", "organisation": "local-authority:BUC"},
        lookups(("local-authority:BUC", "70", "1")), redirects(("1", "2")), "conservation-area",
    )
    assert (verdict["cause"], verdict["confidence"]) == (CAUSE_REDIRECT, "medium")


def test_redirect_of_the_same_reference_without_names_is_left_to_the_publisher():
    verdict = classify(
        source("local-authority:POL", "P/BLR/0051", "P/BLR/0051"),
        {"entity": "2", "name": "P/BLR/0051", "reference": "P/BLR/0051", "organisation": "local-authority:BCP"},
        lookups(("local-authority:POL", "P/BLR/0051", "1")), redirects(("1", "2")), "conservation-area",
    )
    assert verdict["cause"] == CAUSE_PUBLISHER


def test_names_differ():
    assert names_differ("Burghwallis", "River Wey")
    assert not names_differ("ST. MARYS DUNSFOLD", "St Marys Dunsfold")
    assert not names_differ("Stone", "Stone Conservation Area")
    assert not names_differ("", "River Wey")


# --- classification

def test_redirect_bringing_a_different_feature_is_high_confidence():
    verdict = classify(
        source(HE, "1045", "Burghwallis"),
        entity("44016424", "River Wey", EHA),
        lookups((HE, "1045", "44006677")),
        redirects(("44006677", "44016424")),
        "conservation-area",
    )
    assert verdict["cause"] == CAUSE_REDIRECT
    assert verdict["confidence"] == "high"
    assert verdict["redirect_chain"] == "44006677 -> 44016424"


def test_redirect_without_names_to_compare_is_medium_confidence():
    verdict = classify(
        source(DNC, "SHLAA1", ""), entity("2", "", DNC),
        lookups((DNC, "SHLAA1", "1")), redirects(("1", "2")), "conservation-area",
    )
    assert (verdict["cause"], verdict["confidence"]) == (CAUSE_REDIRECT, "medium")


def test_redirect_of_the_same_feature_is_left_to_the_publisher():
    verdict = classify(
        source(HE, "1", "Bodmin"), entity("2", "BODMIN", "local-authority:CON"),
        lookups((HE, "1", "1")), redirects(("1", "2")), "conservation-area",
    )
    assert verdict["cause"] == CAUSE_PUBLISHER


def test_lookup_putting_another_publishers_record_on_the_entity():
    verdict = classify(
        source(HE, "2486", "Bircher"), entity("44000730", "Aldermaston", WBK),
        lookups((HE, "2486", "44000730")), {}, "conservation-area",
    )
    assert (verdict["cause"], verdict["confidence"]) == (CAUSE_LOOKUP, "high")


def test_publisher_reusing_its_own_reference_is_not_an_internal_fix():
    verdict = classify(
        source("local-authority:SWK", "68", "THE ROEBUCK"), entity("1", "Site allocation NSP29", "local-authority:SWK"),
        lookups(("local-authority:SWK", "68", "1")), {}, "conservation-area",
    )
    assert verdict["cause"] == CAUSE_PUBLISHER


def test_no_lookup_or_lookup_now_elsewhere_is_unresolved():
    assert classify(source(HE, "9", "X"), entity("1", "Y", WBK), {}, {}, "conservation-area")["cause"] == CAUSE_UNRESOLVED
    verdict = classify(source(HE, "9", "X"), entity("1", "Y", WBK), lookups((HE, "9", "5")), {}, "conservation-area")
    assert verdict["cause"] == CAUSE_UNRESOLVED


# --- one row per source record

def test_reissued_coordinates_collapse_to_one_row():
    rows = pd.DataFrame([
        {"dataset": "conservation-area", "entity": "1", "source_reference": "1426", "source_name": "Thornbury",
         "km_from_current_geometry": 125.6, "still_published": False, "first_collected": "2021-09-06",
         "last_collected": "2024-01-01", "fact": "a", "cause": CAUSE_LOOKUP},
        {"dataset": "conservation-area", "entity": "1", "source_reference": "1426", "source_name": "Thornbury",
         "km_from_current_geometry": 125.7, "still_published": True, "first_collected": "2024-02-01",
         "last_collected": "2026-10-10", "fact": "b", "cause": CAUSE_LOOKUP},
    ])
    collapsed = collapse_facts(rows)
    assert len(collapsed) == 1
    row = collapsed.iloc[0]
    assert row["km_from_current_geometry"] == 125.7
    assert bool(row["still_published"])
    assert (row["first_collected"], row["last_collected"]) == ("2021-09-06", "2026-10-10")
    assert row["fact"] == "a;b"
