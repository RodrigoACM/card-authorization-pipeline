# 0002. Aggregated input grain

**Decision.** A batch row is a count of authorizations and an amount at date × hour × brand × card variant × response code. There are no individual transactions, card numbers, or NSUs.

**Why.** It mirrors how a daily authorization report is fed, keeps every batch small (up to a few hundred rows a day), and avoids anything that looks like card data.

**Trade-offs.** Tracing stops at the aggregated row of a batch: a single authorization cannot be followed. Amounts are integer cents of a single currency (Brazilian real), so there is no currency field.
