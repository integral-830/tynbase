BEGIN;
UPDATE public.orders SET id = 10 WHERE id = 8;
UPDATE public.orders SET id = 8 WHERE id = 10;
INSERT INTO public.orders (id, status, pad) VALUES (7, 1, 'g04')
    ON CONFLICT (id) DO UPDATE SET status = excluded.status;
SAVEPOINT skipped_write;
UPDATE public.orders SET status = 2 WHERE id = 9;
ROLLBACK TO SAVEPOINT skipped_write;
UPDATE public.orders SET status = 3 WHERE id = 8;
UPDATE public.orders SET status = 0 WHERE id = 8;
COMMIT;
