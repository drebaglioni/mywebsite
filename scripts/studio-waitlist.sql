-- The waitlist behind the Studio page (Supabase). People can add themselves, and nobody can read the list through the site:
-- the page may only call join_waitlist, which answers nothing either way.
create table public.waitlist (
    id bigint generated always as identity primary key,
    email text not null check (length(email) <= 254 and email ~ '^[^@[:space:]]+@[^@[:space:]]+\.[^@[:space:]]+$'),
    piece text not null check (length(piece) between 1 and 40),
    colour text not null check (length(colour) between 1 and 40),
    label text check (length(label) between 1 and 40),          -- the one they picked, if they did
    joined_at timestamptz not null default now(),
    unique (email, piece, colour)
);
create index waitlist_joined_at on public.waitlist (joined_at);
alter table public.waitlist enable row level security;
revoke all on public.waitlist from anon, authenticated;

create function public.join_waitlist(email text, piece text, colour text, label text default null) returns void
language plpgsql security definer set search_path = '' as $$
begin
    -- A machine that floods the form is stopped here.
    if (select count(*) from public.waitlist w where w.joined_at > now() - interval '1 hour') >= 500 then
        raise exception 'Too many at once';
    end if;
    -- Somebody who joins again keeps their place. A label they pick then takes the place of the one before.
    insert into public.waitlist as w (email, piece, colour, label)
    values (lower(trim(join_waitlist.email)), join_waitlist.piece, join_waitlist.colour, join_waitlist.label)
    on conflict on constraint waitlist_email_piece_colour_key do update set label = coalesce(excluded.label, w.label);
end $$;
revoke all on function public.join_waitlist(text, text, text, text) from public, authenticated;
grant execute on function public.join_waitlist(text, text, text, text) to anon;

-- What keeps a free project from being paused: .github/workflows/waitlist-awake.yml calls stay_awake a few times a day,
-- and it only notes when.
create table public.awake (
    only_row boolean primary key default true check (only_row),
    last_call timestamptz not null default now()
);
insert into public.awake default values;
alter table public.awake enable row level security;
revoke all on public.awake from anon, authenticated;

create function public.stay_awake() returns void
language sql security definer set search_path = '' as $$
    update public.awake set last_call = now() where only_row;
$$;
revoke all on function public.stay_awake() from public, authenticated;
grant execute on function public.stay_awake() to anon;
