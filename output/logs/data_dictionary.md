# Dictionnaire de données — Crimes 2001 to Present (`ijzp-q8t2`)

Source : métadonnées officielles du portail (https://data.cityofchicago.org/api/views/ijzp-q8t2.json), récupérées le 20 décembre 2026 par `src/download_data.py`. Les 21 colonnes ci-dessous sont celles de l'extraction 2021–2025 (descriptions originales en anglais).

| Colonne | Type | Description |
|---|---|---|
| `id` | number | Unique identifier for the record. |
| `case_number` | text | The Chicago Police Department RD Number (Records Division Number), which is unique to the incident. |
| `date` | calendar_date | Date when the incident occurred. this is sometimes a best estimate. |
| `block` | text | The partially redacted address where the incident occurred, placing it on the same block as the actual address. |
| `iucr` | text | The Illinois Uniform Crime Reporting code. This is directly linked to the Primary Type and Description. See the list of IUCR codes at https://data.cityofchicago.org/d/c7ck-438e. |
| `primary_type` | text | The primary description of the IUCR code. |
| `description` | text | The secondary description of the IUCR code, a subcategory of the primary description. |
| `location_description` | text | Description of the location where the incident occurred. |
| `arrest` | checkbox | Indicates whether an arrest was made. |
| `domestic` | checkbox | Indicates whether the incident was domestic-related as defined by the Illinois Domestic Violence Act. |
| `beat` | text | Indicates the beat where the incident occurred.  A beat is the smallest police geographic area – each beat has a dedicated police beat car.  Three to five beats make up a police sector, and three sectors make up a police district.  The Chicago Police Department has 22 police districts.    See the beats at https://data.cityofchicago.org/d/aerh-rz74. |
| `district` | text | Indicates the police district where the incident occurred.  See the districts at https://data.cityofchicago.org/d/fthy-xz3r. |
| `ward` | number | The ward (City Council district) where the incident occurred.  See the wards at https://data.cityofchicago.org/d/sp34-6z76. |
| `community_area` | text | Indicates the community area where the incident occurred.  Chicago has 77 community areas.   See the community areas at https://data.cityofchicago.org/d/cauq-8yn6. |
| `fbi_code` | text | Indicates the crime classification as outlined in the FBI's National Incident-Based Reporting System (NIBRS).See the Chicago Police Department listing of these classifications at https://gis.chicagopolice.org/pages/crime_details. |
| `x_coordinate` | number | The x coordinate of the location where the incident occurred in State Plane Illinois East NAD 1983 projection.  This location is shifted from the actual location for partial redaction but falls on the same block. |
| `y_coordinate` | number | The y coordinate of the location where the incident occurred in State Plane Illinois East NAD 1983 projection. This location is shifted from the actual location for partial redaction but falls on the same block. |
| `year` | number | Year the incident occurred. |
| `updated_on` | calendar_date | Date and time the record was last updated. |
| `latitude` | number | The latitude of the location where the incident occurred. This location is shifted from the actual location for partial redaction but falls on the same block. |
| `longitude` | number | The longitude of the location where the incident occurred. This location is shifted from the actual location for partial redaction but falls on the same block. |
