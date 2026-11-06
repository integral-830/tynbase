WITH changed AS (UPDATE public.orders SET pad = repeat('x', 2048) WHERE id BETWEEN 1 AND 1000001 RETURNING 1)
SELECT 1 / (count(*) = 1000000)::integer FROM changed;
