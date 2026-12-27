-- What comes in:  landing/people/doctor/certificates_<yyyyMMdd>.json, a FHIR
--                 Bundle from the company's doctor with patients and their
--                 health certificates for work offshore
-- What it makes:  nordhavet.silver.patient_numbers, which of the doctor's
--                 patients is which of our people, and
--                 nordhavet.silver.health_certificates, the certificate of each
--
-- A Bundle holds resources of several types. Two flows read the same files, and
-- each takes its own. What to take can be given as options of their own, as in
-- the first flow, or in one object, FHIR_CONFIG, as in the second.
--
-- The whole resource comes along as df_resource_json. It has the name and the
-- day of birth, which nobody needs here, so it is left out.
--
-- What to look for, day by day:
--   30 March  a certificate that had run out is renewed: the same id, version 2
--   31 March  one is unfit for a while, and one is new

PIPELINE health_certificates
  DESCRIPTION 'Who is fit to go offshore, and until when'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'people', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW patient_numbers
  TYPE fhir
  SOURCE nh_files PATH 'landing/people/doctor'
  INTO nordhavet.silver.patient_numbers
  COLUMNS (
    person_no        STRING AS identifier_0_value VIRTUAL,
    df_resource_json EXCLUDE
  )
  KEYS (id)
  WITH (
    FILE_PATTERN       = 'certificates_*.json',
    RESOURCE_TYPES     = 'Patient',
    MATERIALIZED_PATHS = 'id, identifier_0_value',
    ENCODING           = 'utf-8'
  );

FLOW health_certificates
  TYPE fhir
  SOURCE nh_files PATH 'landing/people/doctor'
  INTO nordhavet.silver.health_certificates
  COLUMNS (
    patient_id       STRING AS split_part(subject_reference, '/', 2) VIRTUAL,
    valid_from       DATE   AS CAST(effectiveperiod_start AS DATE) VIRTUAL,
    valid_to         DATE   AS CAST(effectiveperiod_end AS DATE) VIRTUAL,
    verdict          STRING AS valuecodeableconcept_coding_0_code VIRTUAL,
    df_resource_json EXCLUDE
  )
  KEYS (id)
  WITH (
    FILE_PATTERN = 'certificates_*.json',
    FHIR_CONFIG  = '{
      "resource_types": ["Observation"],
      "materialized_paths": ["id", "status", "subject_reference", "effectivePeriod_start", "effectivePeriod_end",
                             "valueCodeableConcept_coding_0_code"]
    }'
  );
