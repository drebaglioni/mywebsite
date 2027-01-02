# Words, waitlist and orders on the Studio page

Everything here is set in `data/swag.json`. After any change to it, raise the number after `swag.json?v=` in `swag.html` and
`scripts/studio.js`, the same in both, so browsers fetch the new file.

## The words

`"what"` says what a piece is, for people who can't see the pictures. `"line"` would be a sentence on the page; no piece has one now. `"facts"` are the plain details: they only come up on the garment when somebody presses Details, and without any there is no such link.

## The waitlist

Pointed at, or tapped, a garment is covered by its own cloth, which says Sold out and, under it, Join the waitlist. Pressing it opens the waitlist. People leave one email address, and the piece, the colour and the label they picked, if any, are saved with it in a
Supabase table made by `scripts/studio-waitlist.sql`. The page can only add to the list; it can't read it.
`"waitlist": { "url": …, "key": … }` says where that is: the address ends in `/rest/v1/rpc/join_waitlist` and the key is the
*publishable* one, which is meant to be public. Never put a secret key there. With no address, the button isn't shown.
A piece with `"waitlist": false` in its `"order"`, such as SF, only says that it is sold out.

A free Supabase project is paused when it is hardly used for a week. Sign-ups then fail, and the page offers an email instead.
`.github/workflows/waitlist-awake.yml` uses it a few times a day so that doesn't happen; the table `awake` says when it last did.
GitHub stops such a schedule when nothing in the repository has changed for 60 days. It can be turned on again under Actions.
Only a paid Supabase plan is never paused.

# Orders

Each colour has its own payment page, made in Stripe. The site only links to it, so no card details ever touch the site.
The switch is in `data/swag.json`, under each piece.

## Shut (how it is now)

```json
"order": { "open": false, "shut": "Sold out", "price": "" }
```

The page shows the words in `shut`, and they can't be pressed. Change them to say something else, such as `Coming soon`.

## Opening

1. In Stripe, make one Payment Link per colour. Turn on shipping addresses, choose the countries you ship to, add a shipping price, and limit the number of payments to what you have.
2. Paste each link into that colour's `"order": ""`.
3. Set `"price"` to what people pay, for example `"$45"`. It is shown under the line. It must match the price in Stripe.
4. Set `"open"` to `true`.

A colour without a link keeps the sold-out words, so one colour can sell out on its own: empty its `"order"`.

## Shutting again

Set `"open"` back to `false`, raise the number again, and turn the links off in Stripe too: anyone who saved a link can still pay until you do.
