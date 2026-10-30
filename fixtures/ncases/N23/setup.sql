CREATE TABLE public.n23_orders (
    id integer PRIMARY KEY,
    value integer NOT NULL
);
INSERT INTO public.n23_orders (id, value) VALUES (7, 0);
CREATE FUNCTION public.n23_bump() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE public.n23_orders SET value = 2 WHERE id = NEW.id;
    RETURN NULL;
END
$$;
-- The WHEN clause stops the nested update from firing the trigger again.
CREATE TRIGGER n23_bump AFTER UPDATE ON public.n23_orders
    FOR EACH ROW WHEN (NEW.value = 1) EXECUTE FUNCTION public.n23_bump();
