"""WP4 features (plan 6.2) as plain Python: location -> state_code, title -> job_family / seniority / title_norm.

build_gold applies these on the driver to the *distinct* locations and titles (tens of thousands of strings,
not millions of rows) and broadcast-joins the result back, so the per-row work stays in Spark SQL.
Pure functions, unit-tested without Spark.
"""

from __future__ import annotations

import csv
import io
import re

US_STATES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California", "CO": "Colorado",
    "CT": "Connecticut", "DE": "Delaware", "DC": "District of Columbia", "FL": "Florida", "GA": "Georgia",
    "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa", "KS": "Kansas",
    "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine", "MD": "Maryland", "MA": "Massachusetts",
    "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi", "MO": "Missouri", "MT": "Montana",
    "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico",
    "NY": "New York", "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma",
    "OR": "Oregon", "PA": "Pennsylvania", "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota",
    "TN": "Tennessee", "TX": "Texas", "UT": "Utah", "VT": "Vermont", "VA": "Virginia", "WA": "Washington",
    "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming",
}
CA_PROVINCES = {
    "AB": "Alberta", "BC": "British Columbia", "MB": "Manitoba", "NB": "New Brunswick",
    "NL": "Newfoundland and Labrador", "NS": "Nova Scotia", "NT": "Northwest Territories", "NU": "Nunavut",
    "ON": "Ontario", "PE": "Prince Edward Island", "QC": "Quebec", "SK": "Saskatchewan", "YT": "Yukon",
}
CODES = {**{k: "US" for k in US_STATES}, **{k: "CA" for k in CA_PROVINCES}}

# ", XX" codes that are also common country codes (Israel, India, Germany, Colombia, ...). They count only when
# the same part does not name a known foreign city or country.
AMBIGUOUS = {"IL", "IN", "DE", "CO", "AR", "PE", "NL", "SK", "ID", "PA", "MA", "AL", "GA", "SC", "NE", "ME",
             "MT", "MS", "NT", "LA"}
US_NAMES = {"US", "USA", "U.S.", "U.S.A.", "UNITED STATES", "UNITED STATES OF AMERICA", "AMERICA"}
CA_NAMES = {"CA", "CAN", "CANADA"}
FOREIGN_COUNTRIES = (
    "united kingdom|uk|england|scotland|ireland|germany|france|spain|portugal|italy|netherlands|belgium|"
    "switzerland|austria|poland|sweden|norway|denmark|finland|czech republic|czechia|romania|greece|"
    "israel|india|pakistan|china|japan|korea|singapore|australia|new zealand|philippines|indonesia|"
    "vietnam|thailand|malaysia|brazil|mexico|colombia|argentina|chile|peru|uae|united arab emirates|"
    "saudi arabia|egypt|nigeria|kenya|south africa|turkey|ukraine|emea|apac|latam|europe")
_FOREIGN_RE = re.compile(r"\b(?:" + FOREIGN_COUNTRIES + r")\b", re.I)
_CODE_RE = re.compile(r",\s*([A-Z]{2})\b")
# case-sensitive on purpose: lower-case " or " separates places, "Portland, OR" must not be split
_SPLIT_RE = re.compile(r"\s*(?:;|\||/|\n|\s&\s|•|\s+or\s+)\s*")
_REMOTE_RE = re.compile(r"^\W*(remote|anywhere|hybrid|distributed|virtual)\W*$", re.I)

_NAME_TO_CODE = {v.lower(): k for k, v in {**US_STATES, **CA_PROVINCES}.items()}
_NAME_TO_CODE.pop("washington")              # "Washington" alone is usually DC or a street; see below
_NAME_TO_CODE["washington state"] = "WA"
_NAME_TO_CODE["state of washington"] = "WA"
_NAME_TO_CODE["québec"] = "QC"
_NAME_RE = re.compile(r"\b(" + "|".join(sorted(map(re.escape, _NAME_TO_CODE), key=len, reverse=True)) + r")\b",
                      re.I)


def _norm_country(c: str | None) -> str | None:
    if c is None or not c.strip():
        return None
    u = c.strip().upper()
    if u in US_NAMES:
        return "US"
    if u in CA_NAMES:
        return "CA"
    return "OTHER"


class LocationMapper:
    """location_raw (+ Lever/Ashby country, Ashby region) -> state/province code or None (plan 6.2)."""

    def __init__(self, city_rows: list[dict]):
        self.cities: dict[str, str | None] = {}     # lower(city) -> code, or None for a known foreign city
        for r in city_rows:
            city = (r.get("city") or "").strip()
            if city:
                self.cities[city.lower()] = (r.get("state_code") or "").strip().upper() or None
        names = sorted(self.cities, key=len, reverse=True)
        self._city_re = re.compile(r"\b(" + "|".join(map(re.escape, names)) + r")\b", re.I) if names else None

    def _part_codes(self, part: str) -> set[str]:
        if _REMOTE_RE.match(part):
            return set()
        city_hits = [m.lower() for m in self._city_re.findall(part)] if self._city_re else []
        foreign = bool(_FOREIGN_RE.search(part)) or any(self.cities[c] is None for c in city_hits)
        codes: set[str] = set()
        for c in _CODE_RE.findall(part):                    # ② ", XX"
            if c in CODES and not (c in AMBIGUOUS and foreign):
                codes.add(c)
        for n in _NAME_RE.findall(part):                    # ③ full state / province names
            codes.add(_NAME_TO_CODE[n.lower()])
        for c in city_hits:                                 # ④ big cities
            if self.cities[c]:
                codes.add(self.cities[c])
        return codes

    def __call__(self, loc: str | None, country: str | None = None, region: str | None = None) -> str | None:
        cn = _norm_country(country)
        if cn == "OTHER":
            return None
        allowed = {k for k, v in CODES.items() if cn is None or v == cn}
        if region and region.strip():                       # ① Ashby addressRegion
            r = region.strip()
            code = r.upper() if r.upper() in CODES else _NAME_TO_CODE.get(r.lower())
            if code is None and r.lower() == "washington":
                code = "WA"
            if code in allowed:
                return code
        if not loc or not loc.strip():
            return None
        found: set[str] = set()
        for part in _SPLIT_RE.split(loc):
            if part and part.strip():
                found |= self._part_codes(part)
        found &= allowed
        return found.pop() if len(found) == 1 else None    # several states, or none (e.g. only "Remote")


# ---------------------------------------------------------------- titles

def parse_rules(text: str) -> dict[str, dict[str, str]]:
    """title_rules.yaml -> {"job_family": {name: regex}, "seniority": {...}} (order kept).

    Uses PyYAML when installed; otherwise a tiny parser for the flat two-level format the file uses.
    """
    try:
        import yaml
        return yaml.safe_load(text)
    except ImportError:
        pass
    out: dict[str, dict[str, str]] = {}
    section = None
    for line in text.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if not line.startswith((" ", "\t")):
            section = line.split(":", 1)[0].strip()
            out[section] = {}
            continue
        key, val = line.strip().split(":", 1)
        val = val.strip()
        if val.startswith("'") and val.endswith("'"):
            val = val[1:-1].replace("''", "'")
        out[section][key.strip()] = val
    return out


class TitleClassifier:
    FAMILIES = ["engineering", "data_ml", "product", "design", "sales", "marketing", "customer",
                "operations", "g_and_a", "other"]
    SENIORITY = ["intern_newgrad", "ic", "senior", "staff_plus", "manager_plus"]

    def __init__(self, rules: dict[str, dict[str, str]]):
        self.family = [(k, re.compile(v, re.I)) for k, v in rules["job_family"].items()]
        self.seniority = [(k, re.compile(v, re.I)) for k, v in rules["seniority"].items()]

    @staticmethod
    def _first(rules, title):
        for name, rx in rules:
            if rx.search(title):
                return name
        return None

    def __call__(self, title: str | None) -> tuple[str, str]:
        t = title or ""
        return (self._first(self.family, t) or "other", self._first(self.seniority, t) or "ic")


def title_norm(title: str | None) -> str | None:
    """Lower case, punctuation -> space, collapsed whitespace (used for repost matching)."""
    if title is None:
        return None
    t = re.sub(r"[^0-9a-z]+", " ", title.lower()).strip()
    return t or None


def read_csv_text(text: str) -> list[dict]:
    return list(csv.DictReader(io.StringIO(text)))
