---
chapter: "Practice"
---
# Exam day

## The week before

- Take [Mock exam 2](mock-exam-2.md) if you haven't. Re-read the chapters for any section under 80%.
- For online proctoring: run the delivery partner's **system check** on the computer and network you'll use, and clear the desk and room.
- Check the ID you'll show matches your registration name exactly.

## The evening before

- Read the [cheat sheet](cheat-sheet.md) once, slowly. Don't start new topics.
- Sleep. A tired reader misses the one word ("streaming", "least", "external") that decides a question.

## During the exam

You have **120 minutes for 60 questions**, so about 2 minutes each.

1. **Read the last line first.** It tells you what's being asked: the *best* option, the *least effort*, the *most cost-effective*, the *first* thing to check.
2. **Underline the constraint in your head.** Typical deciders: streaming vs batch, managed vs external, serverless vs classic, "without rewriting", "new tables are added weekly", "partner doesn't use Databricks".
3. **Eliminate**, don't search for the perfect answer. Two options are usually wrong on a fact (a privilege that doesn't exist, a feature on the wrong table type). Choose between the remaining two by the constraint.
4. **Prefer the managed, declarative, current-name answer** when two options would both work: Predictive Optimization over scheduled OPTIMIZE, ABAC over per-table views, AUTO CDC over hand-written MERGE in a pipeline, liquid clustering over partitioning, bundles over UI-built jobs.
5. **Flag and move on** after 3 minutes on one question. Come back at the end.
6. **Never leave a question blank**: there's no penalty for guessing.
7. Watch for "choose two" questions and select exactly two.

## Classic traps

| Trap | Reality |
|---|---|
| "Increase shuffle partitions" for one giant task | That's skew; more partitions don't split a hot key |
| "REVOKE on the table" when the grant is on the schema | No effect: inherited |
| "Predictive Optimization" on external tables | Managed tables only |
| "Run now" after a mid-job failure | Repair run re-runs only failed + dependent tasks |
| "Spark UI" for serverless | Use the query profile |
| PK constraint "prevents duplicates" | Informational only |
| DELETE "erases" a GDPR subject | Needs REORG PURGE (with DVs) and VACUUM |
| Plain stream on a table with updates | Fails; use CDF or `skipChangeCommits` |
| Unsalted hash = anonymous | It's pseudonymous at best and reversible by dictionary |
| Old product names | The exam uses the new ones (see the [glossary](../appendix/glossary.md)) |

## After the exam

You'll see a provisional pass or fail on screen; the certificate and badge follow by email. If you pass, add it to LinkedIn and your resume next to the Associate certification.
