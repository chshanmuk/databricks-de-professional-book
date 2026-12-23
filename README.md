# Databricks Certified Data Engineer Professional: The Complete Study Book

**Author: Chadaram Shanmuk**

A complete, exam-focused textbook for the **Databricks Certified Data Engineer Professional** exam (exam guide dated October 9, 2026). It covers all 9 exam sections and all 45 objectives, with animated diagrams, runnable code, exam traps, end-of-chapter questions and two timed mock exams.

- **Read online:** https://chshanmuk.github.io/databricks-de-professional-book/
- **PDF:** [databricks-de-professional-book.pdf](https://chshanmuk.github.io/databricks-de-professional-book/databricks-de-professional-book.pdf) (built automatically on every change)

## What's inside

| Part | Chapters | Exam weight |
|---|---|---|
| Start here | How to use the book, exam format, what you need, objective coverage map | |
| Foundations | 0. Spark, Delta Lake and Unity Catalog refresher | |
| 1 · Developing code | 1. Bundles and dependencies · 2. UDFs · 3. Pipelines and Auto Loader · 4. AUTO CDC and SCD · 5. Lakeflow Jobs · 6. Testing · 7. Stateful streaming | 23% |
| 2 · Ingestion | 8. Ingestion (files, message buses, CDC, Lakeflow Connect) · 9. OpenSharing, Clean Rooms, Federation | 12% |
| 3 · Manipulation | 10. Windows, joins, VARIANT, AI functions · 11. Data quality | 12% |
| 4 · Monitoring | 12. System tables, APIs, event logs, alerts | 10% |
| 5 · Cost & performance | 13. Delta optimization · 14. Query profiles and Spark tuning | 15% |
| 6 · Security | 15. ACLs, ABAC, PII, erasure | 8% |
| 7 · Governance | 16. Tags, comments, permission inheritance | 5% |
| 8 · Debug & deploy | 17. Debugging and repairs · 18. Bundles, Git folders, CI/CD | 10% |
| 9 · Modeling | 19. Layouts, dimensional models, MVs, metric views | 5% |
| Practice | Mock exam 1, Mock exam 2 (60 timed questions each), cheat sheet, exam day | |

Every chapter has: concept → internals → code → exam traps → how the exam asks → lab → key takeaways → practice questions with explained answers.

## Build it yourself

```bash
pip install -r requirements.txt
mkdocs serve          # http://127.0.0.1:8000
mkdocs build --strict # static site in ./site
```

Animations are plain HTML/SVG pages in `docs/assets/animations/`, written as Python specs in `scripts/anim/` (run `python3 scripts/anim/ch13_14.py`, for example) and assembled with `scripts/build_anim.sh`. The three playgrounds are hand-written HTML in the same folder. Worked scenarios are generated from `scripts/scenarios/*.py` and placed into the chapters by `scripts/insert_extras.py`. Mock exams are generated from `scripts/mocks/*.py` with `scripts/mocks/gen.py`.

## Publishing

`.github/workflows/publish.yml` builds the site, prints the PDF with headless Chrome, and deploys both to GitHub Pages on every push to `main`. In the repository settings, set **Pages → Source** to **GitHub Actions** once.

## Notes

All content is original. It doesn't reproduce Databricks documentation or commercial exam material, and the practice questions are not real exam questions. Databricks, Delta Lake, Apache Spark and related names are trademarks of their respective owners; this book is independent and not endorsed by Databricks.

© 2026 Chadaram Shanmuk
