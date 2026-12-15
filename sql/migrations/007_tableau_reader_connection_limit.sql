-- Raise tableau_reader's connection limit from 5 to 30.
-- Tableau Desktop opens several connections per workbook (one per parallel
-- query, plus the ones kept by every open window), so a dashboard with a dozen
-- sheets failed with "too many connections for role tableau_reader".
-- 30 still caps the login well below max_connections (100 by default).
ALTER ROLE tableau_reader CONNECTION LIMIT 30;
