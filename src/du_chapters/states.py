"""US state codes and names.

Domain reference data, shared by the extractor (which filters the source on it)
and the transformer (which normalises onto it). It lived in ``extract.py`` until
the import graph made the problem obvious: ``transform`` was reaching into the
I/O layer for a lookup table that has nothing to do with I/O.
"""

from __future__ import annotations

_NAMES = (
    "AL:ALABAMA,AK:ALASKA,AZ:ARIZONA,AR:ARKANSAS,CA:CALIFORNIA,CO:COLORADO,"
    "CT:CONNECTICUT,DE:DELAWARE,DC:DISTRICT OF COLUMBIA,FL:FLORIDA,GA:GEORGIA,"
    "HI:HAWAII,ID:IDAHO,IL:ILLINOIS,IN:INDIANA,IA:IOWA,KS:KANSAS,KY:KENTUCKY,"
    "LA:LOUISIANA,ME:MAINE,MD:MARYLAND,MA:MASSACHUSETTS,MI:MICHIGAN,MN:MINNESOTA,"
    "MS:MISSISSIPPI,MO:MISSOURI,MT:MONTANA,NE:NEBRASKA,NV:NEVADA,NH:NEW HAMPSHIRE,"
    "NJ:NEW JERSEY,NM:NEW MEXICO,NY:NEW YORK,NC:NORTH CAROLINA,ND:NORTH DAKOTA,"
    "OH:OHIO,OK:OKLAHOMA,OR:OREGON,PA:PENNSYLVANIA,RI:RHODE ISLAND,SC:SOUTH CAROLINA,"
    "SD:SOUTH DAKOTA,TN:TENNESSEE,TX:TEXAS,UT:UTAH,VT:VERMONT,VA:VIRGINIA,"
    "WA:WASHINGTON,WV:WEST VIRGINIA,WI:WISCONSIN,WY:WYOMING"
)

FULL_NAMES: dict[str, str] = {
    code: name for code, name in (e.split(":", 1) for e in _NAMES.split(","))
}

_BY_NAME = {name: code for code, name in FULL_NAMES.items()}


def is_code(value: str) -> bool:
    """Whether ``value`` is a two-letter alphabetic state code."""
    return len(value) == 2 and value.isalpha()


def normalise(value: object) -> str | None:
    """Return a two-letter upper-case code, or ``None`` if unrecognised.

    Accepts both conventions, because the source column is free text and may
    hold either ``CA`` or ``California``.
    """
    if value is None:
        return None
    text = str(value).strip().upper()
    if not text:
        return None
    return text if is_code(text) else _BY_NAME.get(text)
