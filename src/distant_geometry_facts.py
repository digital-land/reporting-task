import argparse
import logging
import math
import os
import re
import sqlite3
import tempfile

import pandas as pd
import shapely

from utils import get_http_session, read_csv_with_retry

logger = logging.getLogger(__name__)

FILES_URL = os.environ.get("FILES_URL", "https://files.planning.data.gov.uk")
ORGS_URL = f"{FILES_URL}/organisation-collection/dataset/organisation.csv"
DATASETS_URL = "https://raw.githubusercontent.com/digital-land/specification/main/specification/dataset.csv"

OUTPUT_FILE = "distant_geometry_facts.csv"

# A geometry fact is "distant" when its centroid is more than MIN_DISTANCE_KM from the
# centroid of the entity's current geometry, and more than SIZE_MULTIPLE times the size of
# that geometry (the square root of its area). The second test stops large shapes being
# flagged just because their boundary was redrawn; points have no size, so only the first applies.
MIN_DISTANCE_KM = 2
SIZE_MULTIPLE = 10

# Each dataset is read from its sqlite file, as no fact-level parquet is published. The
# largest (tree, tree-preservation-zone, listed-building-outline, scheduled-monument,
# flood-risk-zone) are 7-26 GB, so are skipped by default to keep the nightly run reasonable.
DEFAULT_MAX_DOWNLOAD_MB = 2500

GEOMETRY_FIELDS = ("geometry", "point")
KM_PER_DEGREE = 111.32

# How a distant fact's source row reached the entity. Only the first two are a fix on our
# side; the others are counted in the console summary but not written to the report.
CAUSE_REDIRECT = "redirect"
CAUSE_LOOKUP = "lookup-to-another-publishers-entity"
CAUSE_PUBLISHER = "publisher-data"
CAUSE_UNRESOLVED = "unresolved"
INTERNAL_CAUSES = (CAUSE_REDIRECT, CAUSE_LOOKUP)

OUTPUT_COLUMNS = [
    "dataset",
    "entity",
    "entity_name",
    "entity_reference",
    "entity_organisation",
    "entity_organisation_name",
    "cause",
    "confidence",
    "suggested_action",
    "km_from_current_geometry",
    "source_organisation",
    "source_organisation_name",
    "source_reference",
    "source_name",
    "lookup_entity",
    "redirect_chain",
    "still_published",
    "first_collected",
    "last_collected",
    "endpoint_url",
    "fact",
    "geometry_facts_on_entity",
]


def parse_args():
    parser = argparse.ArgumentParser(
        description="Report geometry facts far from their entity's current geometry that "
        "were put there by a redirect or lookup on our side."
    )
    parser.add_argument("--output-dir", type=str, required=True, help="Directory to save the output CSV")
    parser.add_argument(
        "--datasets", type=str, default="",
        help="Comma-separated datasets to check (default: every geography dataset under the size limit)",
    )
    parser.add_argument(
        "--max-download-mb", type=int, default=DEFAULT_MAX_DOWNLOAD_MB,
        help="Skip datasets whose sqlite file is larger than this",
    )
    return parser.parse_args()


# --- lookups and redirects, resolved the way the pipeline does (digital-land-python LookupPhase)

_normalise_pattern = re.compile(r"[^a-z0-9-]")


def normalise(value) -> str:
    return re.sub(_normalise_pattern, "", str(value or "").lower())


def lookup_key(prefix="", reference="", organisation="") -> str:
    organisation = str(organisation or "").replace("local-authority-eng", "local-authority")
    return ",".join(["", normalise(prefix), normalise(reference), normalise(organisation)])


def build_lookups(lookup: pd.DataFrame) -> dict:
    """
    {resource: {key: entity}}, with "" for lookups that apply to every resource. A later
    row with the same key replaces an earlier one, as it does when the pipeline loads lookup.csv.
    """
    lookups = {}
    for row in lookup.itertuples(index=False):
        if not row.entity:
            continue
        key = lookup_key(row.prefix, row.reference, row.organisation)
        lookups.setdefault(row.resource or "", {})[key] = str(row.entity)
    return lookups


def resolve_lookup(lookups: dict, prefix: str, reference: str, organisations, resource: str = "") -> str:
    """The entity the pipeline would give a row: by organisation and reference, then by reference alone."""
    table = dict(lookups.get("", {}))
    table.update(lookups.get(resource, {}))
    for organisation in organisations:
        entity = table.get(lookup_key(prefix, reference, organisation))
        if entity:
            return entity
    return table.get(lookup_key(prefix, reference), "")


def build_redirects(old_entity: pd.DataFrame) -> dict:
    moved = old_entity[old_entity["status"].astype(str) == "301"]
    return dict(zip(moved["old-entity"].astype(str), moved["entity"].astype(str)))


def redirect_chain(entity: str, redirects: dict) -> list:
    """[entity, next, ..., final], stopping on a loop."""
    chain = [str(entity)]
    while chain[-1] in redirects and redirects[chain[-1]] not in chain:
        chain.append(redirects[chain[-1]])
    return chain


# --- distance

def haversine_km(x1, y1, x2, y2):
    x1, y1, x2, y2 = map(math.radians, (x1, y1, x2, y2))
    a = math.sin((y2 - y1) / 2) ** 2 + math.cos(y1) * math.cos(y2) * math.sin((x2 - x1) / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(a))


def centroid_and_size(wkt):
    """(x, y, size_km) for a WKT geometry in WGS84, or None if it can't be read."""
    if not wkt:
        return None
    try:
        geometry = shapely.from_wkt(wkt)
    except Exception:
        return None
    if geometry is None or geometry.is_empty:
        return None
    centroid = geometry.centroid
    area_km2 = geometry.area * KM_PER_DEGREE ** 2 * math.cos(math.radians(centroid.y))
    return centroid.x, centroid.y, math.sqrt(max(area_km2, 0))


def is_distant(km: float, size_km: float) -> bool:
    return km > MIN_DISTANCE_KM and km > SIZE_MULTIPLE * size_km


# --- names

_layer_id_pattern = re.compile(r"^[A-Za-z0-9_]+\.\d+$")


def real_name(name, reference) -> str:
    """
    The name, or "" when it can't identify a feature: a copy of the reference ("63", "BLR_24"),
    a bare number, or a GIS layer and object id ("Article_4_Direction_s__Aylesbury_Vale_.9").
    """
    name = str(name or "").strip()
    if not name or name.isdigit() or _layer_id_pattern.match(name):
        return ""
    if normalise(name) == normalise(reference):
        return ""
    return name


def names_differ(a, b) -> bool:
    """True when two names are clearly different features. Blank names can't be compared."""
    a = re.sub(r"[^a-z0-9]", "", str(a or "").lower())
    b = re.sub(r"[^a-z0-9]", "", str(b or "").lower())
    if not a or not b:
        return False
    return a not in b and b not in a


# --- classification

def classify(source: dict, entity: dict, lookups: dict, redirects: dict, prefix: str) -> dict:
    """
    Work out how a distant fact's source row reached this entity.

    source: organisations (list), reference, name, resource
    entity: entity, name, reference, organisation
    """
    lookup_entity = ""
    for organisation in source["organisations"] or [""]:
        lookup_entity = resolve_lookup(lookups, prefix, source["reference"], [organisation], source["resource"])
        if lookup_entity:
            source_organisation = organisation
            break
    else:
        source_organisation = (source["organisations"] or [""])[0]
        lookup_entity = resolve_lookup(lookups, prefix, source["reference"], [], source["resource"])

    result = {"lookup_entity": lookup_entity, "source_organisation": source_organisation, "redirect_chain": ""}
    if not lookup_entity:
        return {**result, "cause": CAUSE_UNRESOLVED, "confidence": ""}

    chain = redirect_chain(lookup_entity, redirects)
    if chain[-1] != str(entity["entity"]):
        # config has changed since the dataset was built
        return {**result, "cause": CAUSE_UNRESOLVED, "confidence": ""}

    source_name = real_name(source["name"], source["reference"])
    entity_name = real_name(entity["name"], entity.get("reference", ""))
    different = names_differ(source_name, entity_name)
    comparable = bool(source_name) and bool(entity_name)

    if len(chain) > 1:
        result["redirect_chain"] = " -> ".join(chain)
        if different:
            return {**result, "cause": CAUSE_REDIRECT, "confidence": "high"}
        if not comparable:
            if normalise(source["reference"]) == normalise(entity.get("reference", "")):
                # same reference on both sides: the same record re-keyed, with the publisher's
                # older coordinates wrong (e.g. Poole's 2018 brownfield points now under BCP)
                return {**result, "cause": CAUSE_PUBLISHER, "confidence": ""}
            return {**result, "cause": CAUSE_REDIRECT, "confidence": "medium"}
        # same name: the redirect is right, the old source's coordinates were wrong
        return {**result, "cause": CAUSE_PUBLISHER, "confidence": ""}

    if source_organisation and source_organisation != entity["organisation"] and different:
        return {**result, "cause": CAUSE_LOOKUP, "confidence": "high"}
    return {**result, "cause": CAUSE_PUBLISHER, "confidence": ""}


def suggested_action(row, collection: str) -> str:
    where = f"{row['source_organisation_name'] or row['source_organisation']} ref {row['source_reference']}"
    named = f" '{row['source_name']}'" if row["source_name"] else ""
    distance = f"{row['km_from_current_geometry']:.0f} km from '{row['entity_name']}'"
    if row["cause"] == CAUSE_REDIRECT:
        return (
            f"Check redirect {row['redirect_chain']} in pipeline/{collection}/old-entity.csv: "
            f"it brings {where}{named} onto this entity, {distance}."
        )
    return (
        f"Check lookup {row['source_organisation']},{row['source_reference']} -> {row['lookup_entity']} "
        f"in pipeline/{collection}/lookup.csv: it puts {where}{named} on this entity, {distance}."
    )


# --- reading a dataset

def download(url: str, path: str):
    session = get_http_session()
    with session.get(url, stream=True, timeout=600) as response:
        response.raise_for_status()
        with open(path, "wb") as f:
            for chunk in response.iter_content(chunk_size=1 << 20):
                f.write(chunk)


def download_size_mb(url: str):
    try:
        response = get_http_session().head(url, timeout=60)
        if response.status_code != 200:
            return None
        return int(response.headers.get("Content-Length", 0)) / 1e6
    except Exception:
        return None


def _temp_table(con, name: str, columns: list, rows):
    con.execute(f"DROP TABLE IF EXISTS temp.{name}")
    con.execute(f"CREATE TEMP TABLE {name} ({', '.join(columns)})")
    con.executemany(f"INSERT INTO temp.{name} VALUES ({', '.join('?' * len(columns))})", rows)


def find_distant_facts(con) -> pd.DataFrame:
    """Geometry and point facts far from their entity's current geometry, one row per fact."""
    facts = pd.read_sql(
        """
        SELECT f.entity, f.field, f.fact, f.value
        FROM fact f
        JOIN (SELECT entity, field FROM fact WHERE field IN ('geometry', 'point')
              GROUP BY entity, field HAVING count(*) > 1) m
          ON m.entity = f.entity AND m.field = f.field
        """,
        con,
    )
    if facts.empty:
        return facts
    _temp_table(con, "multi", ["entity"], [(e,) for e in facts["entity"].unique().tolist()])
    current = pd.read_sql(
        """
        SELECT e.entity, e.name, e.reference, e.organisation_entity, e.geometry, e.point
        FROM entity e JOIN temp.multi m ON m.entity = e.entity
        """,
        con,
    ).set_index("entity")

    rows = []
    for (entity, field), group in facts.groupby(["entity", "field"]):
        if entity not in current.index:
            continue
        here = centroid_and_size(current.at[entity, field])
        if here is None:
            continue
        for fact in group.itertuples(index=False):
            there = centroid_and_size(fact.value)
            if there is None:
                continue
            km = haversine_km(here[0], here[1], there[0], there[1])
            if is_distant(km, here[2]):
                rows.append({
                    "entity": entity,
                    "field": field,
                    "fact": fact.fact,
                    "km_from_current_geometry": round(km, 2),
                    "geometry_facts_on_entity": len(group),
                    "entity_name": current.at[entity, "name"],
                    "entity_reference": current.at[entity, "reference"],
                    "organisation_entity": current.at[entity, "organisation_entity"],
                })
    return pd.DataFrame(rows)


def source_rows(con, facts: list) -> pd.DataFrame:
    """The resource rows that supplied each fact, with the reference and name on the same row."""
    _temp_table(con, "distant", ["fact"], [(f,) for f in facts])
    rows = pd.read_sql(
        """
        SELECT fr.fact, fr.resource, fr.entry_number
        FROM fact_resource fr JOIN temp.distant d ON d.fact = fr.fact
        """,
        con,
    )
    if rows.empty:
        return rows
    _temp_table(con, "rows", ["resource", "entry_number"],
                rows[["resource", "entry_number"]].drop_duplicates().itertuples(index=False, name=None))
    values = pd.read_sql(
        """
        SELECT fr.resource, fr.entry_number, fr.field, f.value
        FROM temp.rows r
        JOIN fact_resource fr ON fr.resource = r.resource AND fr.entry_number = r.entry_number
        JOIN fact f ON f.fact = fr.fact
        WHERE fr.field IN ('reference', 'name')
        """,
        con,
    )
    values = values.pivot_table(index=["resource", "entry_number"], columns="field",
                                values="value", aggfunc="first").reset_index()
    for column in ("reference", "name"):
        if column not in values:
            values[column] = ""
    return rows.merge(values, on=["resource", "entry_number"], how="left").fillna("")


def collapse_facts(report: pd.DataFrame) -> pd.DataFrame:
    """
    One row per entity and source record. A publisher re-issuing the same record with slightly
    different coordinates gives a new fact each time, but it is one lookup or redirect to fix.
    """
    if report.empty:
        return report
    keys = ["dataset", "entity", "source_reference", "source_name"]
    report = report.sort_values("last_collected")
    collapsed = report.groupby(keys, as_index=False, sort=False).agg(
        **{column: (column, "last") for column in report.columns if column not in keys
           and column not in ("km_from_current_geometry", "still_published", "first_collected", "fact")},
        km_from_current_geometry=("km_from_current_geometry", "max"),
        still_published=("still_published", "any"),
        first_collected=("first_collected", "min"),
        fact=("fact", lambda facts: ";".join(sorted(set(facts)))),
    )
    return collapsed


def check_dataset(dataset: str, collection: str, sqlite_path: str, orgs: pd.DataFrame) -> pd.DataFrame:
    config = f"{FILES_URL}/config/pipeline/{collection}"
    lookup = read_csv_with_retry(f"{config}/lookup.csv", dtype=str, keep_default_na=False)
    old_entity = read_csv_with_retry(f"{config}/old-entity.csv", dtype=str, keep_default_na=False)
    resources = read_csv_with_retry(f"{FILES_URL}/{collection}-collection/collection/resource.csv",
                                    dtype=str, keep_default_na=False)
    endpoints = read_csv_with_retry(f"{FILES_URL}/{collection}-collection/collection/endpoint.csv",
                                    dtype=str, keep_default_na=False)

    lookups = build_lookups(lookup[lookup["prefix"].isin([dataset, ""])])
    redirects = build_redirects(old_entity)
    org_code = dict(zip(orgs["entity"], orgs["organisation"]))
    org_name = dict(zip(orgs["organisation"], orgs["name"]))
    endpoint_url = dict(zip(endpoints["endpoint"], endpoints["endpoint-url"]))
    resource_info = resources.set_index("resource")

    con = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
    try:
        distant = find_distant_facts(con)
        if distant.empty:
            return pd.DataFrame(columns=OUTPUT_COLUMNS)
        rows = source_rows(con, distant["fact"].tolist())
    finally:
        con.close()

    rows = rows[rows["resource"].isin(resource_info.index)].copy()
    rows["organisations"] = rows["resource"].map(resource_info["organisations"])
    rows["start_date"] = rows["resource"].map(resource_info["start-date"])
    rows["end_date"] = rows["resource"].map(resource_info["end-date"])
    rows["endpoints"] = rows["resource"].map(resource_info["endpoints"])

    report = []
    for fact in distant.itertuples(index=False):
        entity = {
            "entity": str(fact.entity),
            "name": fact.entity_name,
            "reference": fact.entity_reference,
            "organisation": org_code.get(str(fact.organisation_entity), ""),
        }
        fact_rows = rows[rows["fact"] == fact.fact]
        # one line per distinct source record (reference and name) that supplied the fact; the
        # same record can come through resources that list their organisations differently
        for (reference, name), group in fact_rows.groupby(["reference", "name"]):
            latest = group.sort_values("start_date").iloc[-1]
            organisations = sorted({o for value in group["organisations"] for o in str(value).split(";") if o})
            source = {
                "organisations": organisations,
                "reference": reference,
                "name": name,
                "resource": latest["resource"],
            }
            verdict = classify(source, entity, lookups, redirects, dataset)
            report.append({
                "dataset": dataset,
                "entity": entity["entity"],
                "entity_name": fact.entity_name,
                "entity_reference": fact.entity_reference,
                "entity_organisation": entity["organisation"],
                "entity_organisation_name": org_name.get(entity["organisation"], ""),
                "km_from_current_geometry": fact.km_from_current_geometry,
                "source_organisation_name": org_name.get(verdict["source_organisation"], ""),
                "source_reference": reference,
                "source_name": name,
                "still_published": bool((group["end_date"] == "").any()),
                "first_collected": group["start_date"].min(),
                "last_collected": group["start_date"].max(),
                "endpoint_url": endpoint_url.get(str(latest["endpoints"]).split(";")[0], ""),
                "fact": fact.fact,
                "geometry_facts_on_entity": fact.geometry_facts_on_entity,
                **verdict,
            })

    report = collapse_facts(pd.DataFrame(report))
    counts = report["cause"].value_counts().to_dict() if not report.empty else {}
    print(f"  {dataset}: {distant['entity'].nunique()} entities with distant facts; source records by cause {counts}")
    report = report[report["cause"].isin(INTERNAL_CAUSES)].copy()
    if report.empty:
        return pd.DataFrame(columns=OUTPUT_COLUMNS)
    report["suggested_action"] = report.apply(suggested_action, axis=1, collection=collection)
    return report[OUTPUT_COLUMNS]


def geography_datasets(selected: list) -> pd.DataFrame:
    datasets = read_csv_with_retry(DATASETS_URL, dtype=str, keep_default_na=False)
    datasets = datasets[(datasets["typology"] == "geography") & (datasets["end-date"] == "")
                        & (datasets["collection"] != "")]
    if selected:
        datasets = datasets[datasets["dataset"].isin(selected)]
    return datasets[["dataset", "collection"]]


def main(output_dir, selected_datasets=None, max_download_mb=DEFAULT_MAX_DOWNLOAD_MB):
    orgs = read_csv_with_retry(ORGS_URL, dtype=str, keep_default_na=False)
    datasets = geography_datasets(selected_datasets or [])

    reports, skipped = [], []
    with tempfile.TemporaryDirectory() as tmp:
        for dataset, collection in datasets.itertuples(index=False):
            url = f"{FILES_URL}/{collection}-collection/dataset/{dataset}.sqlite3"
            size = download_size_mb(url)
            if size is None or size > max_download_mb:
                skipped.append(f"{dataset} ({'not found' if size is None else f'{size:.0f} MB'})")
                continue
            path = os.path.join(tmp, f"{dataset}.sqlite3")
            try:
                download(url, path)
                reports.append(check_dataset(dataset, collection, path, orgs))
            except Exception as e:
                logger.error(f"Failed to check {dataset}: {e}")
                skipped.append(f"{dataset} (error)")
            finally:
                if os.path.exists(path):
                    os.remove(path)

    reports = [r for r in reports if not r.empty]
    report = pd.concat(reports, ignore_index=True) if reports else pd.DataFrame(columns=OUTPUT_COLUMNS)
    # still being published first, as those come back on every rebuild until the config is fixed
    report["_confidence"] = report["confidence"].map({"high": 0, "medium": 1})
    report = report.sort_values(["still_published", "_confidence", "dataset", "km_from_current_geometry"],
                                ascending=[False, True, True, False]).drop(columns="_confidence")

    if skipped:
        print(f"Skipped: {', '.join(skipped)}")
    print(f"Distant geometry facts to fix on our side: {len(report)} rows, "
          f"{report['entity'].nunique() if not report.empty else 0} entities")

    os.makedirs(output_dir, exist_ok=True)
    output_path = os.path.join(output_dir, OUTPUT_FILE)
    report.to_csv(output_path, index=False)
    print(f"CSV saved: {output_path}")


if __name__ == "__main__":
    args = parse_args()
    selected = [d.strip() for d in args.datasets.split(",") if d.strip()]
    main(args.output_dir, selected, args.max_download_mb)
