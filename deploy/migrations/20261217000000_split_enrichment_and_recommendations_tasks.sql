-- Additive migration: register separate Music Enrichment (hourly small batches)
-- and Populate Recommendations (daily scoring/upload) tasks in tasks.task_configuration.
--
-- migrate:up

INSERT INTO tasks.task_configuration (
    task_name,
    task_description,
    task_priority,
    task_frequency,
    task_start_hour,
    task_stop_hour,
    task_interval,
    api_service_name,
    api_function_name,
    python_execution_function
)
SELECT
    'Music Enrichment',
    'Enriches small batches of tracks and artists from public music APIs',
    999,
    'Hourly',
    0,
    23,
    1,
    'N/A',
    'N/A',
    'pifitness.worker.backend_tasks.run_music_enrichment'
WHERE NOT EXISTS (
    SELECT 1
    FROM tasks.task_configuration
    WHERE python_execution_function = 'pifitness.worker.backend_tasks.run_music_enrichment'
);

INSERT INTO tasks.task_configuration (
    task_name,
    task_description,
    task_priority,
    task_frequency,
    task_start_hour,
    task_stop_hour,
    task_interval,
    api_service_name,
    api_function_name,
    python_execution_function
)
SELECT
    'Populate Recommendations',
    'Scores recommendation candidates and updates (r) child playlists',
    999,
    'Daily',
    5,
    23,
    4,
    'N/A',
    'N/A',
    'pifitness.worker.backend_tasks.populate_recommendations'
WHERE NOT EXISTS (
    SELECT 1
    FROM tasks.task_configuration
    WHERE python_execution_function = 'pifitness.worker.backend_tasks.populate_recommendations'
);

-- migrate:down

DELETE FROM tasks.task_configuration
WHERE python_execution_function IN (
    'pifitness.worker.backend_tasks.run_music_enrichment',
    'pifitness.worker.backend_tasks.populate_recommendations'
);
