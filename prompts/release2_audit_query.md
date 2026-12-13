# Release 2: audit log query

## Prompt

> Extend the query capabilities of the audit log. It can already be filtered by station, category, outcome, operator and free text, and its integrity can be verified. Add the following:
>
> 1. Filtering by date and time range (`from`, `to`) on `GET /api/v1/events` and on the admin `/v1/audit`. Accept dates or ISO 8601 times, convert them to UTC, treat both bounds as inclusive, and let a date-only `to` cover the whole day.
> 2. Filtering by exact event type (`action`), and publish the list of event types present in the log so that the Front can offer it as a selector.
> 3. Exporting the filtered results as CSV or JSON (`GET /api/v1/events/export`), capped at 5000 rows with a truncation indicator. Audit every export, include IP addresses and hashes for administrators only, and protect CSV cells against formula injection.
> 4. From / To pickers, an event type selector and Export CSV / Export JSON buttons on the Front's Logs page, with the filters kept in the URL.
> 5. Tests for the data layer, API_Central and the Front proxy.
>
> Plan the change first and wait for approval before implementing it.
