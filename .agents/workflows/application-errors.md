---
description: Diagnose the errors by reading the application log file
---

# /application-errors

The application has logged one or more recent failures.

Read any relevant files from C:\Users\rickb\vsProjects\PiFitness\.features\active_errors.

That file is a limited export obtained from running "SELECT * from logging.application_events where error_text is not null order by event_time_utc desc" against PRD.

Your task is to:
- Diagnose the error(s) -- which could be varied across all application surfaces and require distinct diagnoses
- Ensure that if these are legitimate errors, that they are causing the background tasks or applications to "fail loudly" by -- at a minimum -- giving a warning popup to the user if run live, or if involved in a background task, ensuring the task is logged as a failure.
- Plan a fix.
- Report out each error, the diagnosis, and planned fix for review by the user.