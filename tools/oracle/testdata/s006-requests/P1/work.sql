\set key random(1, 100)
WITH changed AS (UPDATE public.orders SET status = (coalesce(status, 0) + 1) % 4 WHERE id = :key + (:key >= 10)::integer RETURNING 1)
SELECT 1 / (count(*) = 1)::integer FROM changed;
