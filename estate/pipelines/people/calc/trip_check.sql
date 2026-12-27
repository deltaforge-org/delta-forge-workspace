-- Whether each person of the plan has what the trip takes.
-- Used by trip_check.sql, which stores the rows of the last SELECT.

CREATE TEMP TABLE nordhavet.gold.certificates AS
SELECT p.person_no, c.verdict, c.valid_from, c.valid_to
FROM nordhavet.silver.health_certificates c
JOIN nordhavet.silver.patient_numbers p ON p.id = c.patient_id
WHERE c.status = 'final';

-- A result outside its limits counts until the doctor has judged the person
-- again: until there is a certificate from the day of the result or later.
CREATE TEMP TABLE nordhavet.gold.to_the_doctor AS
SELECT DISTINCT l.person_no
FROM nordhavet.silver.lab_results l
JOIN nordhavet.gold.certificates c ON c.person_no = l.person_no
WHERE l.outside_limits AND CAST(l.reported_at AS DATE) > c.valid_from;

SELECT
  t.trip_no,
  t.person_no,
  t.departs_on,
  t.returns_on,
  p.position,
  CASE
    WHEN p.person_no IS NULL                         THEN 'not in the crew register'
    WHEN c.person_no IS NULL                         THEN 'no health certificate'
    WHEN c.verdict <> 'fit'                          THEN 'not fit'
    WHEN c.valid_to < t.departs_on                   THEN 'health certificate has run out'
    WHEN c.valid_to < t.returns_on                   THEN 'health certificate runs out offshore'
    WHEN d.person_no IS NOT NULL                     THEN 'must see the doctor'
    WHEN s.valid_to IS NULL OR s.valid_to < t.returns_on THEN 'safety course runs out offshore'
    ELSE 'cleared'
  END AS verdict
FROM nordhavet.silver.trips t
LEFT JOIN nordhavet.gold.dim_crew p ON p.person_no = t.person_no AND p.is_current = 1
LEFT JOIN nordhavet.gold.certificates c ON c.person_no = t.person_no
LEFT JOIN nordhavet.gold.to_the_doctor d ON d.person_no = t.person_no
LEFT JOIN nordhavet.silver.courses s ON s.person_no = t.person_no AND s.course = 'Basic safety';
