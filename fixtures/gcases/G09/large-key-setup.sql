CREATE TABLE public.g09_large_key (
    id text PRIMARY KEY,
    value integer NOT NULL
);
INSERT INTO public.g09_large_key (id, value) VALUES (repeat('x', 512), 0);
