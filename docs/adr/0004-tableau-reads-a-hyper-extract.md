# 0004. Tableau reads a Hyper extract

**Decision.** The last task of the batch DAG rebuilds one `.hyper` file from the Gold views. Tableau opens that file; it never connects to PostgreSQL.

**Why.** No database password in Tableau, dashboards open fast, and the workbook keeps its fields and formats because the file keeps its name and columns. Production has its own extract with the same name and schema, so a workbook changes environments by changing folders.

**Trade-offs.** Data is as fresh as the last run. The extract is written to a temporary file and swapped in, because Windows cannot replace a file Tableau holds open.

**Contract.** Because the workbooks bind to column names and types, the extract has a versioned schema contract (`contracts/tableau_extract.json`). A build that breaks it never replaces the published file, and the previous extract is kept beside it.
