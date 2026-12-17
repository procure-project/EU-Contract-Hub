import re
import csv
import os
from collections import defaultdict
import json

with open('data/ca_keywords.json', 'r', encoding='utf-8') as f:
    ca_keywords = json.load(f)

HEALTHCARE_CPV = [33600000,
               33110000,
               33120000, 33130000, 33150000, 33160000, 33170000, 33180000, 33190000,
               33141000, 33141420,
               85100000,
               35113400, 18143000]

CRITICAL_CPV = [18143000, #Protective Gear
                33141420, #Surgical Gloves
                33157400, #Medical breathing devices
                35113400] #Protective and safety clothing


def import_CPVDict():
    result_dict = {}
    module_dir = os.path.dirname(os.path.abspath(__file__))
    file_path = os.path.join(module_dir, 'CPV_Dictionary.csv')
    with open(file_path, 'r') as csvfile:
        reader = csv.reader(csvfile, delimiter=';')
        next(reader) #Header
        for row in reader:
            first_col = row[0]
            second_col = row[1]
            cropped_value = first_col[:8] # Verify if it's 8 digits
            if cropped_value.isdigit() and len(cropped_value) == 8:
                result_dict[cropped_value] = second_col
            else:
                print(f"Skipping invalid entry: {first_col}")
    return result_dict

def cpv_match(categories, cpv_list):
    category_prefixes = [str(i).zfill(8).rstrip('0') for i in categories]
    # A single code may arrive as int or str ("33600000", or "33600000-1" with check digit).
    # Strings used to be iterated character by character, so they never matched.
    if not isinstance(cpv_list, (list, tuple, set)):
        cpv_list = [cpv_list]
    codes = [str(cpv).split("-")[0].strip().zfill(8) for cpv in cpv_list if cpv not in (None, -1, "-", "")]
    return any(any(code.startswith(prefix) for prefix in category_prefixes) for code in codes)

def process_value(value):
    """Process the 'Value' field to filter high and low values."""
    return value if (value > 100) and (value < 10 ** 10) else -1

def process_health_cpv(cpv):
    """Check if the CPV code matches any healthcare CPV."""
    return cpv_match(HEALTHCARE_CPV, cpv) if cpv is not None else False

def process_crit_cpv(cpv):
    """Check if the CPV code matches any critical services CPV."""
    return cpv_match(CRITICAL_CPV, cpv) if cpv is not None and cpv_match(HEALTHCARE_CPV, cpv) else False


def parse_weight(weight):
    """Convert weight to a float, whether it's an integer, a string percentage, or a float."""
    if isinstance(weight, str):
        weight = weight.replace(",", ".").strip()

        # A number, optionally followed by a unit ("60", "60 %", "60 pct.", "60 Punkte").
        # The unit used to be mandatory, so plain "60" (the most common form) became -1.
        match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(\D*)", weight.strip())
        if match:
            weight = match.group(1)  # Extract the numeric part
        else:
            return -1.0  # Fail if the structure doesn't match exactly

    try: #Float conversion
        weight = float(weight)
    except ValueError:
        return -1.0  # Invalid float string

    if isinstance(weight, (int, float)):
        if 1 < weight <= 100:
            return weight/100 #Percentage based weight. We assume percentages below 1% are not reasonable.
        elif 0 <= weight <= 1:
            return weight #Proportion based weight
        else:
            return -1.0  # Out of range
    return -1.0  # Invalid type


def get_main_criterion(criteria):
    """Type (Price / Quality / Cost) with the largest total weight. Weights of -1 mean
    unknown; if no weight is known, the most frequent type wins. (It used to test the
    empty dict it had just created, so it always returned "-".)"""
    if not criteria:
        return "-"
    type_weights = defaultdict(float)
    type_counts = defaultdict(int)
    for crit in criteria:
        crit_type = crit.get("Type")
        if not crit_type or crit_type == "-":
            continue
        type_counts[crit_type] += 1
        weight = crit.get("Weight", -1)
        if isinstance(weight, (int, float)) and weight > 0:
            type_weights[crit_type] += weight
    if type_weights:
        return max(type_weights, key=type_weights.get)
    if type_counts:
        return max(type_counts, key=type_counts.get)
    return "-"




def calculate_p_route(multiple_country, joint_procurement, central_body, ca_type):
    if multiple_country:
        return "Cross Country Procurement"
    elif joint_procurement:
        return "Joint Procurement"
    elif not central_body:
        return "Direct Procurement"
    elif ca_type == "1" or ca_type == "N":
        return "Centralized Procurement at National Level"
    elif ca_type == "3" or ca_type == "R":
        return "Centralized Procurement at Regional Level"
    elif ca_type == "4" or ca_type == "6" or ca_type == "8" or ca_type == "Z":
        return "Centralized Procurement at Unspecified Level"
    else:
        return "Not applicable"

def calculate_p_technique(dynamic_purch, eauction, on_behalf, central_body, fram_agreement, multiple_country):
    return {
        "Framework Agreement": fram_agreement,
        "Dynamic Purchasing Systems" : dynamic_purch,
        "Electronic Auction": eauction,
        "Electronic Catalogue": False,
        "Centralized Purchasing Activities and Central Purchasing Bodies" : on_behalf and central_body,
        "Occasional Joint Procurement": on_behalf and not central_body,
        "Procurement Involving Contracting Authorities from Different Member States": multiple_country
    }

def rule_classify(name, keywords):
    """
    Receives a list of regex patterns (keywords) and matches a single name against it.
    Returns 1 if any keyword matches, else 0.
    """
    if keywords:
        patterns = r"(" + r"|".join(keywords) + r")"
        combined_pattern = re.compile(patterns, re.IGNORECASE)
        # Convert to string and handle NaN/None values
        if name is None or (hasattr(name, 'isna') and name.isna()):
            return False
        name_str = str(name)
        return True if combined_pattern.search(name_str) else False
    else:
        return False
    
# ca_keywords.json is keyed by country name; notices carry ISO codes
# (2 letters in legacy TED XML, 3 letters in eForms).
COUNTRY_NAMES = {
    "AT": "Austria", "AUT": "Austria", "BE": "Belgium", "BEL": "Belgium", "BG": "Bulgaria", "BGR": "Bulgaria",
    "HR": "Croatia", "HRV": "Croatia", "CY": "Cyprus", "CYP": "Cyprus", "CZ": "Czech Republic", "CZE": "Czech Republic",
    "DK": "Denmark", "DNK": "Denmark", "EE": "Estonia", "EST": "Estonia", "FI": "Finland", "FIN": "Finland",
    "FR": "France", "FRA": "France", "DE": "Germany", "DEU": "Germany", "GR": "Greece", "EL": "Greece", "GRC": "Greece",
    "HU": "Hungary", "HUN": "Hungary", "IE": "Ireland", "IRL": "Ireland", "IT": "Italy", "ITA": "Italy",
    "LV": "Latvia", "LVA": "Latvia", "LT": "Lithuania", "LTU": "Lithuania", "LU": "Luxembourg", "LUX": "Luxembourg",
    "MT": "Malta", "MLT": "Malta", "NL": "Netherlands", "NLD": "Netherlands", "PL": "Poland", "POL": "Poland",
    "PT": "Portugal", "PRT": "Portugal", "RO": "Romania", "ROU": "Romania", "SK": "Slovakia", "SVK": "Slovakia",
    "SI": "Slovenia", "SVN": "Slovenia", "ES": "Spain", "ESP": "Spain", "SE": "Sweden", "SWE": "Sweden",
}

def country_name(country):
    if not isinstance(country, str):
        return country
    return COUNTRY_NAMES.get(country.strip().upper(), country)

def calculate_ca_class(name, country, central_body, ca_type, health_cpv):
    if central_body:
        if ca_type == "1":
            return 'Government Public Procurers'
        elif ca_type == "3" or ca_type == "R":
            return 'Regional or Local Public Purchasing Bodies'
        else:
            return 'Central Public Purchasing Bodies'
    else:
        if health_cpv:
            # `if(name, keywords):` was a tuple, always true: every healthcare buyer became
            # 'University Hospital'. The lookup also used ISO codes against country-name keys.
            country = country_name(country)
            hospital_keywords = ca_keywords['whitelist_hospital'].get(country, [])
            if rule_classify(name, hospital_keywords):
                university_hospital_keywords = ca_keywords['whitelist_university_hospital'].get(country, [])
                if rule_classify(name, university_hospital_keywords):
                    return 'University Hospital'
                else:
                    return 'Hospital'
            else:
                return 'Other Healthcare Direct Procurer'
        else:
            return 'Non-Healthcare Direct Procurer'


# ---------------------------------------------------------------------------
# eForms equivalents of the TED-CSV inputs (the CSV does not exist for eForms
# notices, so route / technique / authority class used to be "Unknown").
# Values arrive flattened (ingestion drops listName), but the code lists below
# do not overlap, so plain values are enough.
# ---------------------------------------------------------------------------

# eForms buyer-legal-type -> TED-CSV CAE_TYPE as used by calculate_p_route /
# calculate_ca_class ("1" ministry, "N" national agency, "3" regional/local
# authority, "R" regional/local agency, "5" EU institution, "6" body governed by
# public law, "8" other, "Z" not specified).
EFORMS_LEGAL_TYPE_TO_CAE = {
    "cga": "1",
    "body-pl-cga": "N", "pub-undert-cga": "N", "org-sub-cga": "N",
    "ra": "3", "la": "3",
    "body-pl-ra": "R", "body-pl-la": "R", "pub-undert-ra": "R", "pub-undert-la": "R",
    "org-sub-ra": "R", "org-sub-la": "R", "rl-aut": "R",
    "eu-ins-bod-ag": "5", "eu-int-org": "5", "int-org": "5",
    "body-pl": "6", "pub-undert": "6", "org-sub": "6",
    "spec-rights-entity": "8", "grp-p-aut": "8", "def-cont": "8",
}
FRAMEWORK_CODES = {"fa-wo-rc", "fa-w-rc", "fa-mix"}
DPS_CODES = {"dps-list", "dps-nlist"}

def _as_list(x):
    return x if isinstance(x, list) else ([] if x is None else [x])

def _find_all(o, key):
    """Every value stored under `key`, at any depth of a parsed notice."""
    out = []
    if isinstance(o, dict):
        for k, v in o.items():
            if k == key:
                out.extend(_as_list(v))
            out.extend(_find_all(v, key))
    elif isinstance(o, list):
        for v in o:
            out.extend(_find_all(v, key))
    return out

def _is_true(v):
    return str(v).strip().lower() == "true"

def eforms_legal_types(contracting_party):
    """buyer-legal-type codes of one cac:ContractingParty."""
    codes = []
    for t in _as_list(contracting_party.get("cac:ContractingPartyType")):
        code = t.get("cbc:PartyTypeCode") if isinstance(t, dict) else None
        if isinstance(code, dict):
            code = code.get("#text")
        if code in EFORMS_LEGAL_TYPE_TO_CAE:
            codes.append(code)
    return codes

def eforms_cae_type(legal_types):
    for code in legal_types:
        if code in EFORMS_LEGAL_TYPE_TO_CAE:
            return EFORMS_LEGAL_TYPE_TO_CAE[code]
    return "Z"

def derive_eforms_inputs(notice, buyer_countries, lead_legal_types):
    """Returns the inputs the TED-CSV used to provide, derived from an eForms notice.
    notice: the ingested ContractAwardNotice; buyer_countries: country codes of all buyers;
    lead_legal_types: buyer-legal-type codes of the first buyer."""
    parties = _as_list(notice.get("cac:ContractingParty"))
    central_body = any(_is_true(v) for key in ("efbc:AwardingCPBIndicator", "efbc:AcquiringCPBIndicator")
                       for v in _find_all(notice, key))
    joint_procurement = len(parties) > 1
    systems = {str(v) for v in _find_all(notice, "cbc:ContractingSystemTypeCode")}
    countries = {c for c in buyer_countries if isinstance(c, str) and c not in ("", "-")}
    return {
        "multiple_country": len(countries) > 1,
        "joint_procurement": joint_procurement,
        "central_body": central_body,
        "on_behalf": central_body or joint_procurement,
        "dynamic_purch": bool(systems & DPS_CODES),
        "fram_agreement": bool(systems & FRAMEWORK_CODES),
        "eauction": any(_is_true(v) for v in _find_all(notice, "cbc:AuctionConstraintIndicator")),
        "ca_type": eforms_cae_type(lead_legal_types),
    }

