CREATE SCHEMA IF NOT EXISTS _realtime AUTHORIZATION supabase_admin;
CREATE TABLE public.message (
    id integer PRIMARY KEY,
    owner text NOT NULL,
    room text NOT NULL,
    data text NOT NULL
);
GRANT SELECT, INSERT ON public.message TO anon;
ALTER PUBLICATION supabase_realtime ADD TABLE public.message;
