\set key random(1, 100)
WITH changed AS (UPDATE public.s006_unrelated SET status = (coalesce(status, 0) + 1) % 4 WHERE id = :key RETURNING 1)
SELECT 1 / (count(*) = 1)::integer FROM changed;
