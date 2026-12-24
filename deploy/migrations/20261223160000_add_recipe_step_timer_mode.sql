-- Additive migration: add timer_mode ('once' | 'repeat') to food.recipe_steps.
-- User executes dbmate migrations when launching local DEV.
--
-- migrate:up

ALTER TABLE food.recipe_steps
    ADD COLUMN IF NOT EXISTS timer_mode TEXT NOT NULL DEFAULT 'once';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'recipe_steps_timer_mode_check'
          AND conrelid = 'food.recipe_steps'::regclass
    ) THEN
        ALTER TABLE food.recipe_steps
            ADD CONSTRAINT recipe_steps_timer_mode_check
            CHECK (timer_mode IN ('once', 'repeat'));
    END IF;
END $$;

COMMENT ON COLUMN food.recipe_steps.timer_mode IS 'Timer behavior for the step: once (single countdown) or repeat (offers one-tap restart after finishing).';

-- migrate:down

ALTER TABLE food.recipe_steps
    DROP CONSTRAINT IF EXISTS recipe_steps_timer_mode_check;

ALTER TABLE food.recipe_steps
    DROP COLUMN IF EXISTS timer_mode;
