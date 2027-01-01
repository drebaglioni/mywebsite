# Taking orders on the Studio page

Each hat colour has its own payment page, made in Stripe. The site only links to it, so no card details ever touch the site.
The switch is in `data/swag.json`, under the piece (now only Prompt).

## Shut (how it is now)

```json
"order": { "open": false, "shut": "Sold out", "price": "" }
```

The page shows the words in `shut`, and they can't be pressed. Change them to say something else, such as `Coming soon`.

## Opening

1. In Stripe, make one Payment Link per colour. Turn on shipping addresses, choose the countries you ship to, add a shipping price, and limit the number of payments to the hats you have.
2. Paste each link into that colour's `"order": ""`.
3. Set `"price"` to what the button should say, for example `"$45"`. It must match the price in Stripe.
4. Set `"open"` to `true`.
5. In `swag.html` and `scripts/studio.js`, raise the number after `swag.json?v=` so browsers fetch the new file. It must be the same in both.

A colour without a link keeps the sold-out words, so one colour can sell out on its own: empty its `"order"`.

## Shutting again

Set `"open"` back to `false`, raise the number again, and turn the links off in Stripe too: anyone who saved a link can still pay until you do.
