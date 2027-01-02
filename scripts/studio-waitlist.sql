-- The waitlist behind the Studio page (Supabase). People can add themselves, and nobody can read the list through the site:
-- the page may only call join_waitlist, which answers nothing either way.
create table public.waitlist (
    id bigint generated always as identity primary key,
    email text not null check (length(email) <= 254 and email ~ '^[^@[:space:]]+@[^@[:space:]]+\.[^@[:space:]]+$'),
    piece text not null check (length(piece) between 1 and 40),
    colour text not null check (length(colour) between 1 and 40),
    joined_at timestamptz not null default now(),
    unique (email, piece, colour)
);
create index waitlist_joined_at on public.waitlist (joined_at);
alter table public.waitlist enable row level security;
revoke all on public.waitlist from anon, authenticated;

create function public.join_waitlist(email text, piece text, colour text) returns void
language plpgsql security definer set search_path = '' as $$
begin
    -- A machine that floods the form is stopped here.
    if (select count(*) from public.waitlist w where w.joined_at > now() - interval '1 hour') >= 500 then
        raise exception 'Too many at once';
    end if;
    insert into public.waitlist (email, piece, colour) values (lower(trim(join_waitlist.email)), join_waitlist.piece, join_waitlist.colour)
    on conflict do nothing;
end $$;
revoke all on function public.join_waitlist(text, text, text) from public, authenticated;
grant execute on function public.join_waitlist(text, text, text) to anon;
